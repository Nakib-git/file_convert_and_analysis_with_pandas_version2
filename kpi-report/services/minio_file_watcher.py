"""
MinIO/S3 XML File Watcher Service

This service monitors a MinIO/S3 bucket for new XML files, processes them to extract
counter data organized by cellIdentity, and generates CSV files grouped by 
serial number, site, datetime, and cellIdentity.

Features:
- Multi-threaded processing for handling millions of XML files
- S3/MinIO API with automatic reconnection
- Retry logic with exponential backoff
- processed_files.json tracking to avoid duplicate processing
- Same business logic as FTP and local mode
- Connection pooling for high performance

Filename format: A20251227.0000--600-0005--600_2C7AF4.00103000345
- Serial number: 00103000345
- Site name: 600_2C7AF4
- DateTime extracted from XML: beginTime and endTime attributes
"""

import io
import json
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple
import pandas as pd
import logging
from threading import Thread, Event, Lock
from concurrent.futures import ThreadPoolExecutor, as_completed
import traceback
from functools import wraps
import hashlib
import threading
import os

# Load environment variables FIRST
from dotenv import load_dotenv
load_dotenv()

# Import boto3 for MinIO/S3 operations
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, BotoCoreError, ReadTimeoutError, ConnectTimeoutError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration constants - Read from environment variables
DEFAULT_MAX_RETRIES = 3   # More retries for better reliability
DEFAULT_RETRY_DELAY = 0.5   # Minimal delay for instant recovery
DEFAULT_MAX_WORKERS = int(os.getenv('MINIO_MAX_WORKERS', '50'))  # Read from .env
DEFAULT_BATCH_SIZE = int(os.getenv('MINIO_BATCH_SIZE', '2000'))  # Read from .env
DEFAULT_SKIP_DUPLICATE_CHECK = os.getenv('MINIO_SKIP_DUPLICATE_CHECK', 'false').lower() == 'true'  # Read from .env
DEFAULT_SKIP_CONTENT_HASH = os.getenv('MINIO_SKIP_CONTENT_HASH', 'true').lower() == 'true'  # Read from .env

# Global failure tracking for circuit breaker
_s3_failure_count = 0
_s3_failure_lock = threading.Lock()
_last_s3_failure_time = None
S3_FAILURE_THRESHOLD = 10  # Circuit breaker threshold
S3_FAILURE_RESET_TIME = 300  # Reset failure count after 5 minutes

def record_s3_failure():
    """Record an S3 failure for circuit breaker logic"""
    global _s3_failure_count, _last_s3_failure_time
    with _s3_failure_lock:
        _s3_failure_count += 1
        _last_s3_failure_time = time.time()
        logger.warning(f"S3 failure recorded. Total failures: {_s3_failure_count}")


def should_skip_s3_operations() -> bool:
    """Check if S3 operations should be skipped due to too many failures"""
    global _s3_failure_count, _last_s3_failure_time
    
    with _s3_failure_lock:
        # Reset counter if enough time has passed
        if _last_s3_failure_time and (time.time() - _last_s3_failure_time) > S3_FAILURE_RESET_TIME:
            logger.info(f"Resetting S3 failure count after {S3_FAILURE_RESET_TIME}s timeout")
            _s3_failure_count = 0
            _last_s3_failure_time = None
        
        if _s3_failure_count >= S3_FAILURE_THRESHOLD:
            logger.error(f"S3 circuit breaker OPEN: {_s3_failure_count} failures. Skipping S3 operations.")
            return True
    
    return False


def record_s3_success():
    """Record an S3 success to help reset failure tracking"""
    global _s3_failure_count
    with _s3_failure_lock:
        if _s3_failure_count > 0:
            _s3_failure_count = max(0, _s3_failure_count - 1)
            logger.debug(f"S3 success recorded. Remaining failures: {_s3_failure_count}")


# Global locks for duplicate prevention
_csv_creation_locks = {}  # Dict to store locks per CSV filename
_csv_locks_lock = threading.Lock()  # Lock for the locks dict
_processed_xml_lock = threading.Lock()  # Lock for processed files tracking


def get_csv_creation_lock(csv_filename: str) -> threading.Lock:
    """Get or create a lock for a specific CSV filename to prevent duplicate creation"""
    with _csv_locks_lock:
        if csv_filename not in _csv_creation_locks:
            _csv_creation_locks[csv_filename] = threading.Lock()
        return _csv_creation_locks[csv_filename]


def cleanup_csv_creation_lock(csv_filename: str):
    """Clean up CSV creation lock after processing is complete"""
    with _csv_locks_lock:
        if csv_filename in _csv_creation_locks:
            del _csv_creation_locks[csv_filename]


def generate_content_hash(content: str) -> str:
    """Generate hash for content to detect duplicates and verify integrity"""
    # Normalize content for consistent hashing (handle line endings, whitespace)
    normalized_content = content.strip().replace('\r\n', '\n').replace('\r', '\n')
    return hashlib.md5(normalized_content.encode('utf-8')).hexdigest()[:12]


def retry_on_failure(max_retries=DEFAULT_MAX_RETRIES, delay=DEFAULT_RETRY_DELAY, exceptions=(Exception,), backoff_multiplier=2.0):
    """Decorator to retry functions on failure with exponential backoff"""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None
            current_delay = delay
            
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    last_exception = e
                    
                    # Check if this is a network/connection error that should trigger longer delays
                    is_network_error = any(error_code in str(e).lower() for error_code in ['connection', 'timeout', 'network', 'refused'])
                    
                    # Show clear progress for retries
                    retry_num = attempt + 1
                    
                    if attempt < max_retries - 1:
                        if is_network_error:
                            logger.warning(f"⚠️  Network issue (attempt {retry_num}/{max_retries}): {str(e)[:80]}")
                            logger.info(f"⏳  Retrying in {current_delay:.1f}s... (Not stuck - automatic retry in progress)")
                        else:
                            logger.warning(f"⚠️  Error (attempt {retry_num}/{max_retries}): {str(e)[:80]}")
                            logger.info(f"⏳  Retrying in {current_delay:.1f}s...")
                        
                        time.sleep(current_delay)
                        current_delay *= backoff_multiplier  # Exponential backoff
                    else:
                        logger.error(f"❌ All {max_retries} attempts failed for {func.__name__}: {str(e)[:100]}")
                        logger.error(f"   File processing will continue with other files")
                        
            raise last_exception
        return wrapper
    return decorator


# Counter filter - Only these counters will be included in CSV output
COUNTER_AGGREGATION = {
    "RRC.SuccConnEstab": "sum",
    "RRC.AttConnEstab": "sum",
    "CONTEXT.AttRel.Abnormal": "sum",
    "CONTEXT.AttRel.Normal": "sum",
    "ERAB.NbrSuccEstab": "sum",
    "ERAB.EstabAddSuccNbr.1": "sum",
    "ERAB.EstabAddSuccNbr.2": "sum",
    "ERAB.EstabAddSuccNbr.3": "sum",
    "ERAB.EstabAddSuccNbr.4": "sum",
    "ERAB.EstabAddSuccNbr.5": "sum",
    "ERAB.EstabAddSuccNbr.6": "sum",
    "ERAB.EstabAddSuccNbr.7": "sum",
    "ERAB.EstabAddSuccNbr.8": "sum",
    "ERAB.EstabAddSuccNbr.9": "sum",
    "ERAB.NbrAttEstab": "sum",
    "ERAB.EstabAddAttNbr.1": "sum",
    "ERAB.EstabAddAttNbr.2": "sum",
    "ERAB.EstabAddAttNbr.3": "sum",
    "ERAB.EstabAddAttNbr.4": "sum",
    "ERAB.EstabAddAttNbr.5": "sum",
    "ERAB.EstabAddAttNbr.6": "sum",
    "ERAB.EstabAddAttNbr.7": "sum",
    "ERAB.EstabAddAttNbr.8": "sum",
    "ERAB.EstabAddAttNbr.9": "sum",
    "ERAB.NbrReqRel.Abnormal.1": "sum",
    "ERAB.NbrReqRel.Abnormal.2": "sum",
    "ERAB.NbrReqRel.Abnormal.3": "sum",
    "ERAB.NbrReqRel.Abnormal.4": "sum",
    "ERAB.NbrReqRel.Abnormal.5": "sum",
    "ERAB.NbrReqRel.Abnormal.6": "sum",
    "ERAB.NbrReqRel.Abnormal.7": "sum",
    "ERAB.NbrReqRel.Abnormal.8": "sum",
    "ERAB.NbrReqRel.Abnormal.9": "sum",
    "ERAB.NbrReqRel.Normal.1": "sum",
    "ERAB.NbrReqRel.Normal.2": "sum",
    "ERAB.NbrReqRel.Normal.3": "sum",
    "ERAB.NbrReqRel.Normal.4": "sum",
    "ERAB.NbrReqRel.Normal.5": "sum",
    "ERAB.NbrReqRel.Normal.6": "sum",
    "ERAB.NbrReqRel.Normal.7": "sum",
    "ERAB.NbrReqRel.Normal.8": "sum",
    "ERAB.NbrReqRel.Normal.9": "sum",
    "ERAB.EstabInitSuccNbr.QCI1": "sum",
    "ERAB.EstabInitAttNbr.1": "sum",
    "ERAB.EstabAddAttNbr.1": "sum",
    "ERAB.NbrReqRelEnb.1": "sum",
    "ERAB.NbrReqRelEnb.Normal.QCI1": "sum",
    "ERAB.NbrSuccEstab.1": "sum",
    "ERAB.NbrLeft.1": "sum",
    "S1SIG.ConnEstabSucc": "sum",
    "S1SIG.ConnEstabAtt": "sum",
    "CONTEXT.SuccInitalSetup": "sum",
    "CONTEXT.AttInitalSetup": "sum",
    "CELL.Availability": "weighted_avg",
    "PDCP.UpOctDl": "sum",
    "PDCP.UpOctUl": "sum",
    "RRC.ConnMax": "max",
    "RRC.ConnMean": "mean",
    "PDCP.NbrPktLossDl": "sum",
    "PDCP.NbrPktDl": "sum",
    "PDCP.NbrPktLossUl": "sum",
    "PDCP.NbrPktUl": "sum",
    "RRU.DtchPrbAssnUl": "sum",
    "RRU.PuschPrbTot": "sum",
    "RRU.DtchPrbAssnDl": "sum",
    "RRU.PdschPrbTot": "sum",
    "HO.SuccOutInterEnbX2": "sum",
    "HO.AttOutInterEnbX2": "sum",
    "HO.SuccOutInterEnbS1": "sum",
    "HO.AttOutInterEnbS1": "sum",
    "HO.IntraFreqOutSucc": "sum",
    "HO.IntraFreqOutAtt": "sum",
    "HO.InterFreqOutSucc": "sum",
    "HO.InterFreqOutAtt": "sum",
    "RRU.RSSIMin.Path_1": "min",
    "RRU.RSSIMin.Path_2": "min",
    "RRU.RSSIMax.Path_1": "max",
    "RRU.RSSIMax.Path_2": "max",
    "RRU.RSSI.Path_1": "sum",
    "RRU.RSSI.Path_2": "sum",
    "ERAB.SessionTime.Volte": "sum"
}


class MinIOFileWatcher:
    """
    Watches MinIO/S3 bucket for new XML files and processes them into CSV files
    """
    
    def __init__(
        self,
        minio_endpoint: str,
        minio_access_key: str,
        minio_secret_key: str,
        minio_bucket: str,
        minio_upload_prefix: str,
        minio_output_prefix: str,
        minio_secure: bool = False,
        local_tracking_file: str = "processed_files.json",
        polling_interval: int = 60,
        max_workers: int = DEFAULT_MAX_WORKERS,
        batch_size: int = DEFAULT_BATCH_SIZE,
        serial_site_mapping_file: str = "serial_site_mapping.json",
        max_retries: int = DEFAULT_MAX_RETRIES,
        retry_delay: int = DEFAULT_RETRY_DELAY,
        start_time: Optional[str] = None,
        skip_duplicate_check: bool = DEFAULT_SKIP_DUPLICATE_CHECK,
        skip_content_hash: bool = DEFAULT_SKIP_CONTENT_HASH
    ):
        """
        Initialize the MinIO file watcher
        
        Args:
            minio_endpoint: MinIO server endpoint (e.g., "192.168.68.61:9000")
            minio_access_key: MinIO access key
            minio_secret_key: MinIO secret key
            minio_bucket: Bucket name (e.g., "nybsys")
            minio_upload_prefix: Prefix for XML files (e.g., "test_xml")
            minio_output_prefix: Prefix for CSV files (e.g., "csv_output")
            minio_secure: Use HTTPS (default: False)
            local_tracking_file: Local file to track processed files
            polling_interval: Seconds between checks (default 60)
            max_workers: Number of concurrent workers (default 50)
            batch_size: Save progress every N files (default 2000)
            serial_site_mapping_file: JSON file to store serial_number -> site_name mappings
            max_retries: Maximum retry attempts for operations (default 3)
            retry_delay: Delay between retries in seconds (default 0.5)
            start_time: Optional scheduled start time in HH:MM format
            skip_duplicate_check: Skip file existence checks for speed (default False)
            skip_content_hash: Skip content hashing for speed (default True)
        """
        # Validate configuration
        if max_workers < 1 or max_workers > 100:
            raise ValueError("max_workers must be between 1 and 100")
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        
        self.minio_endpoint = minio_endpoint
        self.minio_access_key = minio_access_key
        self.minio_secret_key = minio_secret_key
        self.minio_bucket = minio_bucket
        self.minio_upload_prefix = minio_upload_prefix.strip('/')
        self.minio_output_prefix = minio_output_prefix.strip('/')
        self.minio_secure = minio_secure
        self.local_tracking_file = local_tracking_file
        self.polling_interval = polling_interval
        self.max_workers = max_workers
        self.batch_size = batch_size
        self.serial_site_mapping_file = serial_site_mapping_file
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.start_time = self._parse_start_time(start_time)
        self.skip_duplicate_check = skip_duplicate_check
        self.skip_content_hash = skip_content_hash
        
        # Create MinIO/S3 clients - separate for listing (with timeout) and data operations (unlimited)
        self.s3_client = self._create_s3_client(for_listing=False)  # For file operations
        self.s3_list_client = self._create_s3_client(for_listing=True)  # For listing only
        
        # Performance metrics
        self._total_processed = 0
        self._start_time = None
        self._last_progress_log = time.time()
        
        # Load processed files from tracking file
        self.processed_files: Set[str] = self._load_processed_files()
        
        # Track failed files to avoid infinite retry loops (filename -> failure_count)
        self.failed_files_tracking_file = 'failed_files.json'
        self.failed_files: Dict[str, int] = self._load_failed_files()
        self.max_file_retries = 5  # Max retries per file before giving up
        
        # Load and manage serial-to-site name mapping
        self.serial_site_mapping: Dict[str, str] = self._load_serial_site_mapping()
        
        # Thread-safe lock for updating processed files and mapping
        self._lock = Lock()
        
        # Batch tracking
        self._pending_processed: Set[str] = set()
        self._processed_count = 0
        self._last_save_time = time.time()
        self._auto_save_interval = 30  # Auto-save every 30 seconds
        
        # Stop event for graceful shutdown
        self._stop_event = Event()
        self._thread: Optional[Thread] = None
        
        # Heartbeat tracking for stall detection
        self._last_heartbeat = time.time()
        self._last_processed_count = 0
        
        logger.info(f"Initialized MinIO File Watcher - HIGH PERFORMANCE MODE")
        logger.info(f"MinIO Endpoint: {self.minio_endpoint}")
        logger.info(f"Bucket: {self.minio_bucket}")
        logger.info(f"Upload prefix: {self.minio_upload_prefix}")
        logger.info(f"Output prefix: {self.minio_output_prefix}")
        logger.info(f"Max workers: {self.max_workers}, Batch size: {self.batch_size}")
        logger.info(f"Performance: Skip duplicate check={self.skip_duplicate_check}, Skip hash={self.skip_content_hash}")
        if self.max_workers >= 50:
            logger.warning("High concurrency mode (50+ workers) - ensure MinIO server can handle load!")
    
    def _create_s3_client(self, for_listing: bool = False):
        """Create MinIO/S3 client with connection pooling and appropriate timeouts"""
        try:
            if for_listing:
                # Listing operations: optimized for large buckets
                config = Config(
                    signature_version='s3v4',
                    retries={
                        'max_attempts': 3,  # Fewer retries for listing (fail fast)
                        'mode': 'adaptive'
                    },
                    max_pool_connections=5,  # Smaller pool for listing
                    connect_timeout=20,      # 20 seconds to connect for listing
                    read_timeout=300         # 5 minutes max per pagination request
                )
            else:
                # Data operations: balanced for throughput and reliability
                config = Config(
                    signature_version='s3v4',
                    retries={
                        'max_attempts': 5,
                        'mode': 'adaptive'
                    },
                    max_pool_connections=min(self.max_workers, 50),  # Cap at 50 connections
                    connect_timeout=15,      # 15 seconds to connect for data ops
                    read_timeout=60          # 60 seconds per file operation
                )
            
            endpoint_url = f"{'https' if self.minio_secure else 'http'}://{self.minio_endpoint}"
            
            s3_client = boto3.client(
                's3',
                endpoint_url=endpoint_url,
                aws_access_key_id=self.minio_access_key,
                aws_secret_access_key=self.minio_secret_key,
                config=config
            )
            
            client_type = "listing" if for_listing else "data operations"
            logger.info(f"S3 client created for {client_type}: {endpoint_url}")
            return s3_client
            
        except Exception as e:
            logger.error(f"Failed to create S3 client: {e}")
            raise
    
    def _parse_start_time(self, start_time_str: Optional[str]) -> Optional[tuple]:
        """Parse start time string in HH:MM format"""
        if not start_time_str or not start_time_str.strip():
            return None
        
        try:
            time_parts = start_time_str.strip().split(':')
            if len(time_parts) != 2:
                raise ValueError("Expected format HH:MM")
            
            hour, minute = int(time_parts[0]), int(time_parts[1])
            
            if not (0 <= hour <= 23 and 0 <= minute <= 59):
                raise ValueError("Invalid hour or minute value")
            
            logger.info(f"Scheduler start time set to: {hour:02d}:{minute:02d}")
            return (hour, minute)
            
        except Exception as e:
            logger.error(f"Invalid start_time format '{start_time_str}': {e}")
            logger.error("Expected format: HH:MM (24-hour format), e.g., '02:00' for 2 AM")
            return None
    
    def _should_start_processing(self) -> bool:
        """Check if processing should start based on scheduled time"""
        if not self.start_time:
            return True  # No schedule, start immediately
        
        now = datetime.now()
        scheduled_hour, scheduled_minute = self.start_time
        current_hour, current_minute = now.hour, now.minute
        
        # Check if current time matches scheduled time (within the same minute)
        if current_hour == scheduled_hour and current_minute == scheduled_minute:
            logger.info(f"Starting processing at scheduled time: {scheduled_hour:02d}:{scheduled_minute:02d}")
            return True
        
        return False
    
    @retry_on_failure(max_retries=DEFAULT_MAX_RETRIES, delay=DEFAULT_RETRY_DELAY, exceptions=(ClientError, BotoCoreError))
    def _list_xml_files(self) -> List[str]:
        """List all XML files in the MinIO bucket with the specified prefix"""
        try:
            xml_files = []
            paginator = self.s3_list_client.get_paginator('list_objects_v2')  # Use listing client
            
            prefix = f"{self.minio_upload_prefix}/" if self.minio_upload_prefix else ""
            
            logger.info(f"Listing files from MinIO (this may take 1-3 minutes for large buckets)...")
            logger.info(f"⚙️  Using 30s connect timeout with 5 retry attempts for reliability")
            
            # Scan all files with progress logging for large buckets
            page_count = 0
            start_time = time.time()
            last_log_time = start_time
            
            for page in paginator.paginate(Bucket=self.minio_bucket, Prefix=prefix):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        key = obj['Key']
                        # Extract filename from full path
                        filename = key.split('/')[-1]
                        if filename.endswith('.xml') or filename.endswith('.XML'):
                            xml_files.append(filename)
                    
                    page_count += 1
                    current_time = time.time()
                    
                    # Progress logging every 10 pages OR every 15 seconds (whichever comes first)
                    if page_count % 10 == 0 or (current_time - last_log_time) >= 15:
                        elapsed = current_time - start_time
                        rate = len(xml_files) / elapsed if elapsed > 0 else 0
                        logger.info(f"📋 Scanning: {len(xml_files)} XML files found | Pages: {page_count} | Rate: {rate:.0f}/sec")
                        last_log_time = current_time
            
            elapsed = time.time() - start_time
            logger.info(f"✓ Scan complete: Found {len(xml_files)} XML files in {elapsed:.1f}s")
            record_s3_success()
            return xml_files
            
        except Exception as e:
            logger.error(f"Error listing XML files from MinIO: {e}")
            record_s3_failure()
            raise
    
    @retry_on_failure(max_retries=1, delay=0.5, exceptions=(ClientError, BotoCoreError))
    def _download_file(self, filename: str) -> str:
        """Download XML file content from MinIO with timeout protection"""
        try:
            key = f"{self.minio_upload_prefix}/{filename}"
            
            response = self.s3_client.get_object(Bucket=self.minio_bucket, Key=key)
            content = response['Body'].read().decode('utf-8')
            
            record_s3_success()
            return content
            
        except (ReadTimeoutError, ConnectTimeoutError) as e:
            logger.warning(f"⏱️ Timeout downloading {filename}: {str(e)[:60]} - will retry later")
            record_s3_failure()
            raise
        except Exception as e:
            logger.warning(f"Download failed for {filename}: {str(e)[:80]} - will retry later")
            record_s3_failure()
            raise
    
    @retry_on_failure(max_retries=1, delay=0.5, exceptions=(ClientError, BotoCoreError))
    def _upload_file(self, filename: str, content: bytes):
        """Upload CSV file to MinIO with timeout protection"""
        try:
            key = f"{self.minio_output_prefix}/{filename}"
            
            self.s3_client.put_object(
                Bucket=self.minio_bucket,
                Key=key,
                Body=content,
                ContentType='text/csv'
            )
            
            logger.debug(f"Uploaded {filename} to MinIO: {self.minio_bucket}/{key}")
            record_s3_success()
            
        except (ReadTimeoutError, ConnectTimeoutError) as e:
            logger.error(f"⏱️ Timeout uploading {filename}: {str(e)[:60]} - will retry later")
            record_s3_failure()
            raise
        except Exception as e:
            logger.error(f"Error uploading {filename} to MinIO: {e}")
            record_s3_failure()
            raise
    
    def _load_processed_files(self) -> Set[str]:
        """Load set of already processed filenames from JSON file"""
        try:
            if Path(self.local_tracking_file).exists():
                with open(self.local_tracking_file, 'r') as f:
                    data = json.load(f)
                    processed = set(data.get('processed_files', []))
                    logger.info(f"Loaded {len(processed)} processed files from {self.local_tracking_file}")
                    return processed
            else:
                logger.info(f"No existing tracking file found at {self.local_tracking_file}")
                return set()
        except Exception as e:
            logger.error(f"Error loading processed files: {e}")
            return set()
    
    def _load_failed_files(self) -> Dict[str, int]:
        """Load dictionary of failed files with attempt counts from JSON file"""
        try:
            if Path(self.failed_files_tracking_file).exists():
                with open(self.failed_files_tracking_file, 'r') as f:
                    data = json.load(f)
                    failed = data.get('failed_files', {})
                    logger.info(f"Loaded {len(failed)} permanently failed files from {self.failed_files_tracking_file}")
                    if failed:
                        logger.warning(f"Files permanently failed (max {self.max_file_retries} attempts): {list(failed.keys())[:10]}{'...' if len(failed) > 10 else ''}")
                    return failed
            else:
                logger.info(f"No existing failed files tracking file found at {self.failed_files_tracking_file}")
                return {}
        except Exception as e:
            logger.error(f"Error loading failed files: {e}")
            return {}
    
    def _save_failed_files(self):
        """Save permanently failed files to JSON file"""
        try:
            with self._lock:
                # Only save files that have reached max retries
                permanently_failed = {filename: count for filename, count in self.failed_files.items() 
                                     if count >= self.max_file_retries}
                
                data = {
                    'failed_files': permanently_failed,
                    'last_updated': datetime.now().isoformat(),
                    'max_retries': self.max_file_retries,
                    'note': 'Files that permanently failed after max retry attempts. Delete file entries to retry them.'
                }
                
                with open(self.failed_files_tracking_file, 'w') as f:
                    json.dump(data, f, indent=2)
                
                if permanently_failed:
                    logger.info(f"Saved {len(permanently_failed)} permanently failed files to {self.failed_files_tracking_file}")
        except Exception as e:
            logger.error(f"Error saving failed files: {e}")
    
    def _save_processed_files(self, force: bool = False):
        """Save processed files to JSON file (batched for performance)"""
        try:
            current_time = time.time()
            time_since_last_save = current_time - self._last_save_time
            
            # Save if forced, or if auto-save interval has elapsed
            should_save = force or (time_since_last_save >= self._auto_save_interval)
            
            if not should_save:
                return
            
            # Gather data while holding lock briefly
            with self._lock:
                processed_files_copy = sorted(list(self.processed_files))
                update_time = datetime.now().isoformat()
                self._last_save_time = current_time
            
            # Write to disk OUTSIDE the lock to prevent blocking other threads
            data = {
                'processed_files': processed_files_copy,
                'last_updated': update_time,
                'note': 'Only successfully processed files are listed here. Pending/in-progress files are NOT included.'
            }
            
            with open(self.local_tracking_file, 'w') as f:
                json.dump(data, f, indent=2)
            
            logger.debug(f"Saved {len(processed_files_copy)} processed files to {self.local_tracking_file}")
                
        except Exception as e:
            logger.error(f"Error saving processed files: {e}")
    
    def _load_serial_site_mapping(self) -> Dict[str, str]:
        """Load serial number to site name mapping from JSON file"""
        try:
            if Path(self.serial_site_mapping_file).exists():
                with open(self.serial_site_mapping_file, 'r') as f:
                    mapping = json.load(f)
                    logger.info(f"Loaded {len(mapping)} serial-site mappings from {self.serial_site_mapping_file}")
                    return mapping
            else:
                logger.info(f"No existing mapping file found at {self.serial_site_mapping_file}")
                return {}
        except Exception as e:
            logger.error(f"Error loading serial-site mapping: {e}")
            return {}
    
    def _save_serial_site_mapping(self):
        """Save serial number to site name mapping to JSON file"""
        try:
            with self._lock:
                with open(self.serial_site_mapping_file, 'w') as f:
                    json.dump(self.serial_site_mapping, f, indent=2)
                logger.debug(f"Saved {len(self.serial_site_mapping)} serial-site mappings")
        except Exception as e:
            logger.error(f"Error saving serial-site mapping: {e}")
    
    def _extract_serial_and_site_from_filename(self, filename: str) -> Tuple[Optional[str], Optional[str]]:
        """
        Extract serial number and site name from filename - same logic as FTP mode
        Format: A20251227.0000--600-0005--600_2C7AF4.00103000345
        Returns: (serial_number, site_name) where site_name is looked up from mapping or defaults to "Unknown"
        """
        try:
            # Remove .xml extension and 'A' prefix
            name = filename.replace('.xml', '').replace('.XML', '').replace('A', '', 1)
            
            # Split by underscore to separate parts
            parts = name.split('_')
            
            if len(parts) < 2:
                logger.warning(f"⚠️  Cannot parse filename format: {filename}")
                return None, None
            
            # Extract serial number from last part: 2C7AF4.00103000345
            serial_part = parts[-1]
            serial_number = serial_part.split('.')[-1] if '.' in serial_part else None
            
            if not serial_number:
                logger.warning(f"⚠️  Could not extract serial number from {filename}")
                return None, None
            
            # Look up site name from serial_site_mapping
            # If found in mapping, use mapped value
            # If not found, use "Unknown" as default
            if serial_number in self.serial_site_mapping:
                site_name = self.serial_site_mapping[serial_number]
                logger.debug(f"📌 Serial {serial_number} found in mapping -> {site_name}")
            else:
                # New serial number not in mapping - add it with "Unknown" as placeholder
                site_name = "Unknown"
                logger.warning(f"⚠️  NEW SERIAL FOUND: {serial_number} - Using default site name: {site_name}")
                
                # Add to mapping (non-blocking, save asynchronously)
                with self._lock:
                    if serial_number not in self.serial_site_mapping:
                        self.serial_site_mapping[serial_number] = site_name
                
                # Save mapping to file (outside lock, in background)
                try:
                    with open(self.serial_site_mapping_file, 'w') as f:
                        json.dump(self.serial_site_mapping, f, indent=2)
                    logger.info(f"✅ Added new serial to mapping: {serial_number} -> {site_name}")
                except Exception as e:
                    logger.warning(f"⚠️  Could not save serial mapping: {e}")
                    # Continue processing even if save fails
            
            return serial_number, site_name
            
        except Exception as e:
            logger.error(f"❌ Error extracting serial/site from {filename}: {e}")
            logger.error(f"   Traceback: {traceback.format_exc()[:200]}")
            return None, None
    
    def _parse_xml_content(self, xml_content: str) -> Tuple[Optional[str], Optional[str], Optional[pd.DataFrame]]:
        """
        Parse XML content and extract beginTime, endTime, and counter data
        Uses same business logic as FTP mode to handle 3GPP XML format with position-based measType elements
        Returns: (beginTime, endTime, dataframe)
        """
        try:
            root = ET.fromstring(xml_content)
            
            # Define namespace for 3GPP XML
            ns = {'ns': 'http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec'}
            
            # Extract beginTime and endTime from measInfo
            begin_time = None
            end_time = None
            
            # Find granularityPeriod element
            granularity_elem = root.find('.//{*}granPeriod')
            if granularity_elem is not None:
                duration = granularity_elem.get('duration', '')
                end_time_str = granularity_elem.get('endTime', '')
                
                if end_time_str:
                    end_time = end_time_str
                    
                    # Calculate begin time from duration (format: PT900S = 900 seconds)
                    if duration.startswith('PT') and duration.endswith('S'):
                        duration_seconds = int(duration[2:-1])
                        end_dt = datetime.fromisoformat(end_time_str.replace('Z', '+00:00'))
                        begin_dt = end_dt - timedelta(seconds=duration_seconds)
                        begin_time = begin_dt.isoformat()
            
            # Extract counter data using FTP mode's position-based parsing logic
            records = []
            
            # Find all measInfo elements
            for meas_info in root.findall('.//ns:measInfo', ns):
                # Extract measType elements with position attributes (3GPP format)
                # Format: <measType p="174">RRC.AttConnEstab</measType>
                meas_types = {}
                for meas_type in meas_info.findall('.//ns:measType', ns):
                    position = meas_type.get('p')
                    name = meas_type.text
                    # Only store counters that we care about (in COUNTER_AGGREGATION)
                    if position and name and name in COUNTER_AGGREGATION:
                        meas_types[position] = name
                
                if not meas_types:
                    continue  # Skip if no relevant counters found
                
                # Extract measValue elements (data rows)
                # Format: <r p="174">38</r>
                for meas_value in meas_info.findall('.//ns:measValue', ns):
                    # Get cellIdentity from measObjLdn attribute
                    # Example: measObjLdn="CellIdentity=26538789,SctpAssoc=1"
                    meas_obj_ldn = meas_value.get('measObjLdn', '')
                    if not meas_obj_ldn:
                        continue
                    
                    # Extract just the cell ID number from measObjLdn
                    # Pattern: CellIdentity=26538789 or LNCEL-123456
                    cell_identity = 'unknown'
                    cell_match = re.search(r'CellIdentity\s*=\s*(\d+)', meas_obj_ldn, re.IGNORECASE)
                    if cell_match:
                        cell_identity = cell_match.group(1)
                    else:
                        # Try LNCEL pattern as fallback
                        cell_match = re.search(r'LNCEL[_-]?(\d+)', meas_obj_ldn, re.IGNORECASE)
                        if cell_match:
                            cell_identity = cell_match.group(1)
                        else:
                            logger.warning(f"Could not extract cellIdentity from: {meas_obj_ldn}")
                    
                    record = {'cellIdentity': cell_identity, 'measObjLdn': meas_obj_ldn}
                    
                    # Extract all r elements (counter values indexed by position)
                    for r_elem in meas_value.findall('.//ns:r', ns):
                        position = r_elem.get('p')
                        value = r_elem.text
                        
                        # Match position to counter name
                        if position in meas_types:
                            counter_name = meas_types[position]
                            # Convert value to numeric if possible
                            if value and value != 'NIL':
                                try:
                                    record[counter_name] = float(value) if '.' in value else int(value)
                                except ValueError:
                                    record[counter_name] = 0
                            else:
                                record[counter_name] = 0
                    
                    # Only add record if it has counter data
                    if len(record) > 1:  # More than just cellIdentity
                        records.append(record)
            
            if not records:
                logger.warning("No counter data found in XML")
                return begin_time, end_time, None
            
            df = pd.DataFrame(records)
            return begin_time, end_time, df
            
        except Exception as e:
            logger.error(f"Error parsing XML: {e}")
            return None, None, None
    
    def _create_csv_filename(
        self,
        serial_number: str,
        site_name: str,
        begin_time: str,
        cell_identity: str,
        content_hash: str = None
    ) -> str:
        """
        Create CSV filename based on metadata - same format as FTP mode
        Format: {serial_number}_{site_name}_{cellIdentity}_{YYYYMMDD_HHMM}[_hash].csv
        Example: 00103000345_2C7AF4_26523429_20251227_0000.csv
        """
        try:
            # Remove timezone info from begin_time
            processed_time = re.sub(r'[+-]\d{2}:?\d{2}$', '', begin_time)
            
            # Parse begin time and format as YYYYMMDD_HHMM
            begin_dt = datetime.fromisoformat(processed_time)
            begin_formatted = begin_dt.strftime('%Y%m%d_%H%M')
            
            # Create filename: {serial}_{site}_{cellIdentity}_{begin_datetime}.csv
            # Do NOT add hash suffix - keep format simple and consistent with FTP mode
            filename = f"{serial_number}_{site_name}_{cell_identity}_{begin_formatted}.csv"
            
            return filename
        except Exception as e:
            logger.error(f"Error creating CSV filename: {e}")
            logger.error(f"Failed parsing begin_time: {begin_time}")
            # Fallback filename
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            fallback_hash = content_hash[:8] if content_hash else 'fallback'
            return f"{serial_number}_{site_name}_{cell_identity}_{timestamp}_{fallback_hash}.csv"
    
    def _generate_csv_files_from_dataframe(self, df: pd.DataFrame, serial_number: str, site_name: str, 
                                           begin_time: str, end_time: str) -> List[Tuple[str, bytes]]:
        """
        Generate CSV files from dataframe - one CSV per row (per cell)
        Same format as FTP mode: removes metadata columns, only counter data
        Returns: List of (csv_filename, csv_content_bytes) tuples
        """
        try:
            csv_files = []
            
            # Iterate through each row in the DataFrame (one CSV per cell)
            for idx, row in df.iterrows():
                cell_identity = row.get('cellIdentity', 'unknown')
                
                # Create single-row dataframe
                row_df = pd.DataFrame([row])
                
                # Remove metadata columns - keep only counter data (same as FTP mode)
                columns_to_drop = ['cellIdentity', 'measObjLdn']
                row_df = row_df.drop(columns=columns_to_drop, errors='ignore')
                
                # Generate CSV content with consistent formatting
                csv_buffer = io.StringIO()
                row_df.to_csv(csv_buffer, index=False, lineterminator='\n')
                csv_content = csv_buffer.getvalue()
                
                # Generate content hash for collision detection
                content_hash = generate_content_hash(csv_content)
                
                # Create CSV filename (same format as FTP mode)
                csv_filename = self._create_csv_filename(
                    serial_number,
                    site_name,
                    begin_time,
                    cell_identity,
                    None  # No hash suffix
                )
                
                csv_files.append((csv_filename, csv_content.encode('utf-8')))
            
            return csv_files
            
        except Exception as e:
            logger.error(f"Error generating CSV files: {e}")
            raise
    
    def _process_single_file(self, filename: str) -> bool:
        """Process a single XML file: download, parse, generate CSVs (one per cell), upload
        
        This function is completely isolated - any error will be caught and logged,
        but will NEVER block other files from processing.
        """
        try:
            # Download XML
            xml_content = self._download_file(filename)
            
            # Extract serial and site from filename
            serial_number, site_name = self._extract_serial_and_site_from_filename(filename)
            if not serial_number:
                error_msg = "Could not extract serial number from filename"
                logger.error(f"❌ FILE ERROR: {filename}")
                logger.error(f"   Reason: {error_msg}")
                return False
            
            # Parse XML
            begin_time, end_time, df = self._parse_xml_content(xml_content)
            if df is None or df.empty:
                error_msg = "No counter data found in XML (DataFrame is None or empty)"
                logger.error(f"❌ FILE ERROR: {filename}")
                logger.error(f"   Reason: {error_msg}")
                return False
            
            # Generate CSV files (one per cell/row) - same as FTP mode
            csv_files = self._generate_csv_files_from_dataframe(
                df, serial_number, site_name, begin_time, end_time
            )
            
            # Upload all CSV files (batch upload for speed)
            for csv_filename, csv_content in csv_files:
                self._upload_file(csv_filename, csv_content)
            
            logger.info(f"✅ SUCCESS: {filename} -> {len(csv_files)} CSVs generated and uploaded")
            return True
            
        except (ReadTimeoutError, ConnectTimeoutError) as e:
            # Timeout - will be retried in next scan
            logger.error(f"❌ FILE ERROR: {filename}")
            logger.error(f"   Reason: TIMEOUT - {str(e)[:100]}")
            logger.info(f"   Action: Will retry in next scan")
            return False
        except KeyboardInterrupt:
            # Let Ctrl+C propagate up
            raise
        except Exception as e:
            # Any other error - log and skip, don't block other files
            logger.error(f"❌ FILE ERROR: {filename}")
            logger.error(f"   Reason: {type(e).__name__}: {str(e)[:150]}")
            logger.error(f"   Traceback: {traceback.format_exc()[:300]}")
            logger.info(f"   Action: Will retry in next scan")
            return False
    
    def _should_process_file(self, filename: str) -> bool:
        """Check if file should be processed"""
        with self._lock:
            return self._should_process_file_unlocked(filename)
    
    def _should_process_file_unlocked(self, filename: str) -> bool:
        """Check if file should be processed (without acquiring lock)"""
        # Check if already processed
        if filename in self.processed_files:
            return False
        
        # Check if permanently failed (max retries reached)
        if self.failed_files.get(filename, 0) >= self.max_file_retries:
            return False
        
        return True
    
    def _process_files_in_batches(self, files: List[str], batch_size: int) -> Tuple[int, int]:
        """Process files in chunks with continuous threading - keeps workers busy without overwhelming memory"""
        total_files = len(files)
        processed_count = 0
        failed_count = 0
        failed_files_list = []  # Track failed files for summary logging
        
        # Process in chunks to limit memory usage (use batch_size for chunk size)
        chunk_size = batch_size
        total_chunks = (total_files + chunk_size - 1) // chunk_size
        
        logger.info(f"Processing {total_files} files in {total_chunks} chunks of {chunk_size}, {self.max_workers} workers per chunk")
        
        for chunk_num in range(total_chunks):
            if self._stop_event.is_set():
                logger.info("Stop event set, halting processing")
                break
            
            # Get chunk of files
            start_idx = chunk_num * chunk_size
            end_idx = min(start_idx + chunk_size, total_files)
            chunk_files = files[start_idx:end_idx]
            
            logger.info(f"Starting chunk {chunk_num + 1}/{total_chunks}: {len(chunk_files)} files")
            
            # Process chunk continuously
            logger.debug(f"Entering _process_chunk_continuously for chunk {chunk_num + 1}")
            chunk_processed, chunk_failed = self._process_chunk_continuously(chunk_files)
            logger.debug(f"Exited _process_chunk_continuously for chunk {chunk_num + 1}")
            processed_count += chunk_processed
            failed_count += chunk_failed
            
            # Collect failed files from this chunk
            with self._lock:
                for filename in chunk_files:
                    if self.failed_files.get(filename, 0) > 0:
                        failed_files_list.append(filename)
            
            # Save progress after each chunk
            self._save_processed_files()
            logger.info(f"Chunk {chunk_num + 1}/{total_chunks} complete: {chunk_processed} processed, {chunk_failed} failed")
        
        logger.info(f"All processing complete: {processed_count} successful, {failed_count} failed out of {total_files} files")
        
        # Log summary of failed files
        if failed_files_list:
            logger.error(f"\n{'='*80}")
            logger.error(f"FAILED FILES SUMMARY - {len(failed_files_list)} files encountered errors")
            logger.error(f"{'='*80}")
            for i, filename in enumerate(failed_files_list[:50], 1):  # Show first 50
                retry_count = self.failed_files.get(filename, 0)
                logger.error(f"{i}. {filename} (attempts: {retry_count})")
            if len(failed_files_list) > 50:
                logger.error(f"... and {len(failed_files_list) - 50} more")
            logger.error(f"{'='*80}\n")
        
        return processed_count, failed_count
    
    def _process_chunk_continuously(self, chunk_files: List[str]) -> Tuple[int, int]:
        """Process files with streaming queue - maintains constant throughput"""
        processed_count = 0
        failed_count = 0
        last_heartbeat = time.time()
        last_save_time = time.time()
        last_progress_count = 0
        last_progress_time = time.time()
        max_stall_time = 60  # Force recovery after 60 seconds of no progress
        
        # Filter files to process
        files_to_process = []
        with self._lock:
            for filename in chunk_files:
                if self._should_process_file_unlocked(filename):
                    self._pending_processed.add(filename)
                    files_to_process.append(filename)
        
        logger.info(f"📋 Chunk has {len(files_to_process)} files to process (filtered from {len(chunk_files)} total)")
        
        if not files_to_process:
            logger.info("⏭️  No files to process in this chunk, skipping")
            return 0, 0
        
        # Track currently processing files for debugging
        processing_files = {}  # future -> (filename, start_time)
        processing_lock = threading.Lock()
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            logger.info(f"🔧 Processing {len(files_to_process)} files with {self.max_workers} workers (streaming mode)")
            
            # Maintain a set of active futures with streaming submission
            active_futures = set()
            file_index = 0
            
            # Submit initial batch (max_workers * 2)
            queue_size = max(self.max_workers * 2, 16)
            while file_index < len(files_to_process) and len(active_futures) < queue_size:
                filename = files_to_process[file_index]
                future = executor.submit(self._process_single_file, filename)
                active_futures.add(future)
                with processing_lock:
                    processing_files[future] = (filename, time.time())
                file_index += 1
            
            logger.info(f"✅ Submitted initial batch: {len(active_futures)} files")
            
            # Process futures as they complete
            from concurrent.futures import wait, FIRST_COMPLETED
            
            while active_futures:
                if self._stop_event.is_set():
                    break
                
                # Wait for at least one future to complete (non-blocking check every 100ms)
                done, pending = wait(active_futures, timeout=0.1, return_when=FIRST_COMPLETED)
                
                current_time = time.time()
                
                # Process completed futures
                for future in done:
                    filename = None
                    for f, (fname, _) in list(processing_files.items()):
                        if f is future:
                            filename = fname
                            break
                    
                    if not filename:
                        active_futures.discard(future)
                        continue
                    
                    # WATCHDOG: Detect complete stall (no progress for 60 seconds)
                    if processed_count > last_progress_count:
                        last_progress_count = processed_count
                        last_progress_time = current_time
                    elif (current_time - last_progress_time) > max_stall_time:
                        logger.error(f"🚨 STALL DETECTED: No progress for {max_stall_time}s!")
                        logger.error(f"   Processed: {processed_count}/{len(files_to_process)}")
                        logger.error(f"   Force shutting down...")
                        executor.shutdown(wait=False, cancel_futures=True)
                        remaining = len(files_to_process) - processed_count
                        logger.warning(f"⚠️  Marked {remaining} files as failed")
                        return processed_count, remaining
                    
                    # Remove from tracking
                    with processing_lock:
                        if future in processing_files:
                            del processing_files[future]
                    
                    # Get result
                    try:
                        success = future.result(timeout=5)
                        
                        with self._lock:
                            if success:
                                self._pending_processed.discard(filename)
                                self.processed_files.add(filename)
                                self._processed_count += 1
                                self._total_processed += 1
                                processed_count += 1
                                
                                if processed_count % 100 == 0:
                                    pct = (processed_count / len(files_to_process) * 100) if len(files_to_process) > 0 else 0
                                    logger.info(f"✅ Milestone: {processed_count}/{len(files_to_process)} ({pct:.1f}%)")
                                
                                if self._total_processed % 500 == 0:
                                    self._last_progress_log = time.time()
                                    if not self._start_time:
                                        self._start_time = time.time()
                            else:
                                self._pending_processed.discard(filename)
                                self.failed_files[filename] = self.failed_files.get(filename, 0) + 1
                                failed_count += 1
                    except Exception as e:
                        logger.error(f"❌ Error on {filename}: {str(e)[:80]}")
                        failed_count += 1
                        with self._lock:
                            self._pending_processed.discard(filename)
                            self.failed_files[filename] = self.failed_files.get(filename, 0) + 1
                    
                    # Remove from active set
                    active_futures.discard(future)
                    
                    # Submit next file to maintain queue size
                    if file_index < len(files_to_process):
                        next_filename = files_to_process[file_index]
                        next_future = executor.submit(self._process_single_file, next_filename)
                        active_futures.add(next_future)
                        with processing_lock:
                            processing_files[next_future] = (next_filename, time.time())
                        file_index += 1
                
                # Heartbeat every 15 seconds
                if current_time - last_heartbeat >= 15:
                    long_running = []
                    active_count = 0
                    with processing_lock:
                        for f, (fname, start_t) in list(processing_files.items()):
                            if f in active_futures:
                                active_count += 1
                                duration = current_time - start_t
                                if duration > 45:
                                    long_running.append((fname, duration))
                    
                    if long_running:
                        long_running.sort(key=lambda x: x[1], reverse=True)
                        files_str = ", ".join([f"{name}({dur:.0f}s)" for name, dur in long_running[:3]])
                        logger.warning(f"💓 {processed_count}/{len(files_to_process)} done | {len(active_futures)} active | SLOW: {files_str}")
                    else:
                        rate = processed_count / (current_time - last_save_time + 1) if (current_time - last_save_time) > 0 else 0
                        logger.info(f"💓 {processed_count}/{len(files_to_process)} | {len(active_futures)} active | {rate:.1f}/s")
                    last_heartbeat = current_time
                
                # Auto-save progress every 30 seconds
                if current_time - last_save_time >= 30:
                    self._save_processed_files()
                    last_save_time = current_time
        
        return processed_count, failed_count
    
    def watch(self):
        """Main watch loop: continuously monitor for new XML files and process them"""
        logger.info("Starting MinIO file watcher...")
        logger.info(f"Target: MinIO bucket '{self.minio_bucket}' at {self.minio_endpoint}")
        logger.info("Skipping initial connection test - will verify on first scan")
        
        while not self._stop_event.is_set():
            try:
                # Check if we should start processing (based on schedule)
                if not self._should_start_processing():
                    logger.debug(f"Waiting for scheduled start time: {self.start_time[0]:02d}:{self.start_time[1]:02d}")
                    time.sleep(60)  # Check every minute
                    continue
                
                # Check circuit breaker
                if should_skip_s3_operations():
                    logger.warning("Too many S3 failures, pausing operations...")
                    time.sleep(60)
                    continue
                
                logger.info("Scanning for new XML files...")
                
                # List all XML files
                all_xml_files = self._list_xml_files()
                
                # Filter out already processed files
                new_files = [f for f in all_xml_files if self._should_process_file(f)]
                
                if new_files:
                    logger.info(f"Found {len(new_files)} new files to process")
                    
                    # Process files in batches
                    processed, failed = self._process_files_in_batches(new_files, self.batch_size)
                    
                    logger.info(f"Completed processing: {processed} successful, {failed} failed")
                else:
                    logger.info("No new files to process")
                
                # Save progress
                self._save_processed_files(force=True)
                
                # Wait before next scan
                logger.info(f"Waiting {self.polling_interval} seconds before next scan...")
                self._stop_event.wait(self.polling_interval)
                
            except KeyboardInterrupt:
                logger.info("Received interrupt signal, stopping...")
                break
            except (ClientError, BotoCoreError, ConnectionError) as e:
                logger.error(f"S3/Network error in watch loop: {e}")
                # Longer wait for connection issues to avoid tight retry loop
                backoff_time = 30
                logger.warning(f"Connection issue detected. Waiting {backoff_time}s before retry...")
                time.sleep(backoff_time)
            except Exception as e:
                logger.error(f"Error in watch loop: {e}")
                logger.error(traceback.format_exc())
                # Wait before retrying
                time.sleep(self.retry_delay)
        
        logger.info("File watcher stopped")
    
    def start(self):
        """Start the file watcher in a background thread"""
        if self._thread and self._thread.is_alive():
            logger.warning("File watcher is already running")
            return
        
        self._stop_event.clear()
        self._thread = Thread(target=self.watch, daemon=True)
        self._thread.start()
        logger.info("File watcher started in background thread")
    
    def stop(self):
        """Stop the file watcher gracefully"""
        logger.info("Stopping file watcher...")
        self._stop_event.set()
        
        if self._thread:
            self._thread.join(timeout=10)
            if self._thread.is_alive():
                logger.warning("File watcher thread did not stop gracefully")
            else:
                logger.info("File watcher stopped successfully")
        
        # Save final state
        self._save_processed_files(force=True)
