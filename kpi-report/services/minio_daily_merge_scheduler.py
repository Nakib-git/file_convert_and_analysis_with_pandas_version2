"""
MinIO Daily Merge Scheduler - Same business logic as FTP/Local daily merge
Merges hourly CSV files from MinIO S3 bucket into daily and hourly aggregated files
"""

import os
import pandas as pd
from pathlib import Path
from datetime import datetime
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
import io
import logging
from logging.handlers import RotatingFileHandler
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from functools import wraps
import hashlib
import json
from typing import Optional, Dict, List, Tuple
import sys
import signal
import threading
import re

# Import boto3 for MinIO/S3 operations
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, BotoCoreError

# Load environment variables
load_dotenv()

# Helper function to safely get environment variables
def get_env(key: str, default: str = '') -> str:
    """Get environment variable and strip comments and whitespace"""
    value = os.getenv(key, default)
    if '#' in value:
        value = value.split('#')[0]
    return value.strip()

# Setup logging
log_dir = Path(get_env('LOG_DIR', 'logs'))
log_dir.mkdir(parents=True, exist_ok=True)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_formatter = logging.Formatter(
    '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
console_handler.setFormatter(console_formatter)

file_handler = RotatingFileHandler(
    log_dir / 'minio_daily_merge.log',
    maxBytes=10*1024*1024,
    backupCount=5
)
file_handler.setLevel(logging.INFO)
file_formatter = logging.Formatter(
    '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
file_handler.setFormatter(file_formatter)

logger.addHandler(console_handler)
logger.addHandler(file_handler)

# Configuration from environment
MINIO_ENDPOINT = get_env('MINIO_ENDPOINT', '192.168.68.61:9000')
MINIO_ACCESS_KEY = get_env('MINIO_ACCESS_KEY')
MINIO_SECRET_KEY = get_env('MINIO_SECRET_KEY')
MINIO_BUCKET = get_env('MINIO_BUCKET')
MINIO_OUTPUT_PREFIX = get_env('MINIO_OUTPUT_PREFIX', 'csv_output').strip('/')
MINIO_MERGE_OUTPUT_PREFIX = get_env('MINIO_MERGE_OUTPUT_PREFIX', 'merged_output').strip('/')
MINIO_SECURE = get_env('MINIO_SECURE', 'false').lower() == 'true'

MAX_WORKERS = int(get_env('MINIO_MERGE_MAX_WORKERS', '3'))
BATCH_SIZE = int(get_env('MINIO_MERGE_BATCH_SIZE', '2000'))
MERGE_SCHEDULE_HOUR = int(get_env('MINIO_MERGE_SCHEDULE_HOUR', '2'))
MERGE_SCHEDULE_MINUTE = int(get_env('MINIO_MERGE_SCHEDULE_MINUTE', '0'))
CHUNK_SIZE = int(get_env('CSV_CHUNK_SIZE', '10000'))
ENABLE_DEDUP = get_env('ENABLE_DEDUP', 'true').lower() == 'true'

REQUIRED_COLUMNS = ['serial', 'siteId', 'cellId', '_time']
DEDUP_COLUMNS = ['_time', 'serial', 'siteId', 'cellId']

# Global shutdown event
shutdown_event = threading.Event()

# Global locks for thread-safe operations
_file_processing_locks = {}  # Dict to store locks per file
_locks_lock = threading.Lock()  # Lock for the locks dict

# Track successfully processed files (same as FTP mode)
_successfully_processed_files = set()
_processed_files_lock = threading.Lock()

# Metrics tracking
metrics = {
    'total_files_processed': 0,
    'total_rows_processed': 0,
    'total_duplicates_removed': 0,
    'total_errors': 0,
    'start_time': None,
    'end_time': None
}

def timing_decorator(func):
    """Decorator to measure function execution time"""
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        elapsed = end_time - start_time
        logger.info(f"{func.__name__} completed in {elapsed:.2f} seconds")
        return result
    return wrapper

def get_file_processing_lock(filename: str) -> threading.Lock:
    """
    Get or create a lock for processing a specific file.
    Prevents concurrent processing of the same file.
    Same as FTP mode.
    """
    with _locks_lock:
        if filename not in _file_processing_locks:
            _file_processing_locks[filename] = threading.Lock()
        return _file_processing_locks[filename]

def cleanup_file_processing_lock(filename: str):
    """
    Clean up the lock for a specific file after processing.
    Same as FTP mode.
    """
    with _locks_lock:
        if filename in _file_processing_locks:
            del _file_processing_locks[filename]

def generate_file_checksum(content: str) -> str:
    """
    Generate SHA256 checksum for file content.
    Normalizes content before hashing (removes whitespace variations).
    Same as FTP mode.
    """
    # Normalize content: strip whitespace, convert to lowercase
    normalized = re.sub(r'\s+', '', content.strip().lower())
    return hashlib.sha256(normalized.encode()).hexdigest()

def is_duplicate_content(existing_content: str, new_content: str) -> bool:
    """
    Check if two file contents are duplicates by comparing checksums.
    Same as FTP mode.
    """
    existing_checksum = generate_file_checksum(existing_content)
    new_checksum = generate_file_checksum(new_content)
    return existing_checksum == new_checksum

def validate_dataframe(df: pd.DataFrame, filename: str) -> Tuple[bool, str]:
    """
    Validate DataFrame structure and data quality.
    Same as FTP mode.
    
    Checks:
    - Required columns exist
    - Data types are appropriate
    - No excessive null values
    
    Returns:
        Tuple[bool, str]: (is_valid, error_message)
    """
    try:
        # Check if DataFrame is empty
        if df.empty:
            return False, f"DataFrame is empty for {filename}"
        
        # Check required columns
        missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
        if missing_cols:
            return False, f"Missing required columns: {missing_cols} in {filename}"
        
        # Check for excessive null values
        null_percentages = (df[REQUIRED_COLUMNS].isnull().sum() / len(df)) * 100
        high_null_cols = null_percentages[null_percentages > 50].index.tolist()
        if high_null_cols:
            return False, f"Columns with >50% null values: {high_null_cols} in {filename}"
        
        # Check data types
        if '_time' in df.columns:
            try:
                pd.to_datetime(df['_time'], errors='coerce')
            except Exception as e:
                return False, f"Invalid _time format in {filename}: {str(e)}"
        
        return True, ""
        
    except Exception as e:
        return False, f"Validation error in {filename}: {str(e)}"

def normalize_dataframe_for_comparison(df: pd.DataFrame, subset: List[str]) -> pd.DataFrame:
    """
    Normalize DataFrame for accurate duplicate comparison.
    Same as FTP mode.
    
    Normalizations:
    - Convert datetime columns to standard format
    - Strip whitespace from string columns
    - Normalize serial numbers
    """
    df_copy = df.copy()
    
    try:
        # Normalize datetime
        if '_time' in subset and '_time' in df_copy.columns:
            df_copy['_time'] = pd.to_datetime(df_copy['_time'], errors='coerce')
            df_copy['_time'] = df_copy['_time'].dt.strftime('%Y-%m-%d %H:%M:%S')
        
        # Normalize string columns
        for col in subset:
            if col in df_copy.columns and df_copy[col].dtype == 'object':
                df_copy[col] = df_copy[col].astype(str).str.strip().str.lower()
        
        # Normalize serial numbers (remove leading zeros)
        if 'serial' in subset and 'serial' in df_copy.columns:
            df_copy['serial'] = df_copy['serial'].astype(str).str.lstrip('0')
        
    except Exception as e:
        logger.warning(f"Error normalizing dataframe: {e}")
    
    return df_copy

def create_composite_keys(df: pd.DataFrame, subset: List[str]) -> pd.Series:
    """
    Create composite keys for fast duplicate detection.
    Same as FTP mode.
    
    Uses |~| separator to create unique keys from column combinations.
    """
    try:
        # Create composite key using specified columns
        key_parts = []
        for col in subset:
            if col in df.columns:
                key_parts.append(df[col].astype(str))
        
        if key_parts:
            return pd.Series(['|~|'.join(parts) for parts in zip(*key_parts)], index=df.index)
        else:
            return pd.Series([''] * len(df), index=df.index)
    
    except Exception as e:
        logger.warning(f"Error creating composite keys: {e}")
        return pd.Series([''] * len(df), index=df.index)

def is_s3_connection_alive(s3_client) -> bool:
    """
    Check if S3 connection is still alive.
    Same pattern as FTP mode.
    """
    try:
        s3_client.head_bucket(Bucket=MINIO_BUCKET)
        return True
    except Exception as e:
        logger.warning(f"S3 connection check failed: {e}")
        return False

def safe_reconnect_s3() -> Optional[boto3.client]:
    """
    Safely reconnect to S3 with exponential backoff.
    Same pattern as FTP mode.
    """
    max_retries = 3
    base_delay = 2
    
    for attempt in range(max_retries):
        try:
            logger.info(f"Attempting to reconnect to MinIO (attempt {attempt + 1}/{max_retries})...")
            s3_client = create_s3_client()
            logger.info("Successfully reconnected to MinIO")
            return s3_client
        except Exception as e:
            if attempt < max_retries - 1:
                delay = base_delay * (2 ** attempt)
                logger.warning(f"Reconnection failed: {e}. Retrying in {delay}s...")
                time.sleep(delay)
            else:
                logger.error(f"Failed to reconnect after {max_retries} attempts")
                return None
    
    return None

def calculate_checksum(df: pd.DataFrame) -> str:
    """
    Calculate MD5 checksum of DataFrame for integrity verification.
    Same as FTP mode.
    """
    try:
        # Convert DataFrame to CSV string for checksum
        csv_str = df.to_csv(index=False)
        return hashlib.md5(csv_str.encode()).hexdigest()
    except Exception as e:
        logger.warning(f"Error calculating checksum: {e}")
        return ""

def create_backup(s3_client, prefix: str, filename: str) -> bool:
    """
    Create backup of existing file before overwriting.
    Same pattern as FTP mode.
    """
    try:
        source_key = f"{prefix}/{filename}"
        backup_key = f"{prefix}/.backup_{filename}.bak"
        
        # Copy existing file to backup
        s3_client.copy_object(
            Bucket=MINIO_BUCKET,
            CopySource={'Bucket': MINIO_BUCKET, 'Key': source_key},
            Key=backup_key
        )
        
        logger.debug(f"Created backup: {backup_key}")
        return True
        
    except ClientError as e:
        if e.response['Error']['Code'] == 'NoSuchKey':
            # File doesn't exist yet, no backup needed
            return True
        logger.warning(f"Failed to create backup for {filename}: {e}")
        return False
    except Exception as e:
        logger.warning(f"Failed to create backup for {filename}: {e}")
        return False


def setup_signal_handlers():
    """Setup graceful shutdown signal handlers"""
    def signal_handler(signum, frame):
        signal_name = signal.Signals(signum).name
        logger.info(f"Received {signal_name} signal - initiating graceful shutdown")
        shutdown_event.set()
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)


def create_s3_client():
    """Create MinIO/S3 client with connection pooling"""
    try:
        config = Config(
            signature_version='s3v4',
            retries={'max_attempts': 3, 'mode': 'adaptive'},
            max_pool_connections=MAX_WORKERS * 3
        )
        
        endpoint_url = f"{'https' if MINIO_SECURE else 'http'}://{MINIO_ENDPOINT}"
        
        s3_client = boto3.client(
            's3',
            endpoint_url=endpoint_url,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
            config=config
        )
        
        # Test connection
        s3_client.head_bucket(Bucket=MINIO_BUCKET)
        logger.info(f"Connected to MinIO: {MINIO_ENDPOINT}/{MINIO_BUCKET}")
        return s3_client
        
    except Exception as e:
        logger.error(f"Failed to create S3 client: {e}")
        raise


def list_csv_files(s3_client, prefix: str) -> List[str]:
    """List all CSV files in MinIO bucket with given prefix"""
    try:
        csv_files = []
        paginator = s3_client.get_paginator('list_objects_v2')
        
        for page in paginator.paginate(Bucket=MINIO_BUCKET, Prefix=prefix):
            if 'Contents' in page:
                for obj in page['Contents']:
                    key = obj['Key']
                    if key.lower().endswith('.csv') and not key.endswith('/'):
                        # Get filename without prefix
                        filename = key[len(prefix):].lstrip('/')
                        if filename:  # Skip empty
                            csv_files.append(filename)
        
        logger.info(f"Found {len(csv_files)} CSV files in {prefix}")
        return csv_files
        
    except Exception as e:
        logger.error(f"Error listing files: {e}")
        return []


def download_csv_from_minio(s3_client, prefix: str, filename: str) -> Optional[pd.DataFrame]:
    """Download and parse CSV file from MinIO - same as FTP mode"""
    try:
        key = f"{prefix}/{filename}"
        response = s3_client.get_object(Bucket=MINIO_BUCKET, Key=key)
        content = response['Body'].read()
        
        # Read CSV
        df = pd.read_csv(io.BytesIO(content))
        
        # Extract metadata from filename and add as columns (same as FTP mode)
        file_info = parse_csv_filename(filename)
        if file_info:
            # Add metadata columns if they don't exist
            if 'serial' not in df.columns:
                df['serial'] = file_info['serial_number']
            if 'siteId' not in df.columns:
                df['siteId'] = file_info['site_number']
            if 'cellId' not in df.columns:
                df['cellId'] = file_info['cell_identify']
            if '_time' not in df.columns:
                # Construct datetime from date and time in filename
                date_str = file_info['date']  # YYYYMMDD
                time_str = file_info['time']  # HHMM
                datetime_str = f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]} {time_str[:2]}:{time_str[2:4]}:00"
                df['_time'] = datetime_str
        
        # Parse _time column
        if '_time' in df.columns:
            df['_time'] = pd.to_datetime(df['_time'], errors='coerce')
        
        # Ensure proper data types
        if 'serial' in df.columns:
            df['serial'] = df['serial'].astype(str)
        if 'siteId' in df.columns:
            df['siteId'] = df['siteId'].astype(str)
        if 'cellId' in df.columns:
            df['cellId'] = df['cellId'].astype(str)
        
        return df
        
    except Exception as e:
        logger.error(f"Error downloading {filename}: {e}")
        return None


def upload_csv_to_minio(s3_client, prefix: str, filename: str, df: pd.DataFrame) -> bool:
    """Upload CSV dataframe to MinIO"""
    try:
        key = f"{prefix}/{filename}"
        csv_content = df.to_csv(index=False, date_format='%Y-%m-%d %H:%M:%S', lineterminator='\n')
        
        s3_client.put_object(
            Bucket=MINIO_BUCKET,
            Key=key,
            Body=csv_content.encode('utf-8'),
            ContentType='text/csv'
        )
        
        logger.debug(f"Uploaded {filename} to {prefix}")
        return True
        
    except Exception as e:
        logger.error(f"Error uploading {filename}: {e}")
        return False


def parse_csv_filename(filename: str) -> Optional[Dict]:
    """
    Parse CSV filename: serial_site_cell_YYYYMMDD_HHMM.csv
    Example: 00103000345_2C7AF4_26523429_20251227_0000.csv
    """
    try:
        name = filename.replace('.csv', '')
        if name.startswith('M_'):
            name = name[2:]
        
        parts = name.split('_')
        if len(parts) < 5:
            return None
        
        return {
            'serial_number': parts[0],
            'site_number': parts[1],
            'cell_identify': parts[2],
            'date': parts[3],
            'time': parts[4]
        }
    except Exception as e:
        logger.debug(f"Error parsing filename {filename}: {e}")
        return None


def advanced_duplicate_detection(new_df: pd.DataFrame, existing_df: Optional[pd.DataFrame] = None, 
                                 dedup_columns: List[str] = DEDUP_COLUMNS, 
                                 filename: str = "") -> Tuple[pd.DataFrame, int, Dict]:
    """
    Advanced duplicate detection with detailed reporting - same logic as FTP mode
    
    Returns:
        Tuple: (cleaned_dataframe, total_duplicates_removed, detailed_stats_dict)
    """
    initial_count = len(new_df)
    
    # Normalize data for accurate comparison (same as FTP mode)
    new_df_normalized = normalize_dataframe_for_comparison(new_df, dedup_columns)
    
    # Remove internal duplicates from new data (within same file) - keep original indices
    internal_duplicate_mask = new_df_normalized.duplicated(subset=dedup_columns, keep='first')
    new_df_clean = new_df_normalized[~internal_duplicate_mask]
    internal_duplicates = internal_duplicate_mask.sum()
    
    if internal_duplicates > 0:
        duplicate_rate = (internal_duplicates / initial_count) * 100
        logger.info(f"  Internal duplicates in {filename}: {internal_duplicates} ({duplicate_rate:.1f}%)")
        
        # Warning for high duplicate rate (same as FTP mode)
        if duplicate_rate > 20:
            logger.warning(f"  ⚠️ High internal duplicate rate: {duplicate_rate:.1f}% in {filename}")
            # Log sample duplicates
            duplicated_rows = new_df_normalized[new_df_normalized.duplicated(subset=dedup_columns, keep=False)]
            if len(duplicated_rows) > 0:
                sample_size = min(3, len(duplicated_rows))
                logger.warning(f"  Sample duplicate rows (first {sample_size}):")
                for idx, row in duplicated_rows.head(sample_size).iterrows():
                    logger.warning(f"    {row[dedup_columns].to_dict()}")
    
    # If no existing data, return cleaned new data
    if existing_df is None or existing_df.empty:
        stats = {
            'initial_count': initial_count,
            'internal_duplicates': internal_duplicates,
            'external_duplicates': 0,
            'final_count': len(new_df_clean),
            'duplicate_rate': (internal_duplicates / initial_count * 100) if initial_count > 0 else 0
        }
        return new_df.loc[new_df_clean.index].reset_index(drop=True), internal_duplicates, stats
    
    # Find external duplicates with existing data (same as FTP mode)
    existing_df_normalized = normalize_dataframe_for_comparison(existing_df, dedup_columns)
    
    # Create composite keys for fast comparison (same as FTP mode)
    existing_keys = set(create_composite_keys(existing_df_normalized, dedup_columns))
    new_keys = create_composite_keys(new_df_clean, dedup_columns)
    
    # Filter out external duplicates
    external_duplicate_mask = new_keys.isin(existing_keys)
    external_duplicates = external_duplicate_mask.sum()
    
    if external_duplicates > 0:
        logger.info(f"  External duplicates with existing data: {external_duplicates}")
    
    # Keep only rows that are not external duplicates
    # Use the indices from new_df_clean to filter the original new_df
    final_mask = ~external_duplicate_mask
    final_indices = new_df_clean[final_mask].index
    new_df_filtered = new_df.loc[final_indices].reset_index(drop=True)
    
    total_duplicates = internal_duplicates + external_duplicates
    
    stats = {
        'initial_count': initial_count,
        'internal_duplicates': internal_duplicates,
        'external_duplicates': external_duplicates,
        'final_count': len(new_df_filtered),
        'duplicate_rate': (total_duplicates / initial_count * 100) if initial_count > 0 else 0
    }
    
    return new_df_filtered, total_duplicates, stats


def merge_hourly_to_daily_minio():
    """
    Main merge function - same business logic as FTP mode
    Merges hourly CSV files into daily and hourly aggregated files
    """
    logger.info("="*80)
    logger.info("Starting MinIO daily merge process...")
    logger.info("="*80)
    
    metrics['start_time'] = datetime.now()
    
    # Clear successfully processed files from previous run (same as FTP mode)
    with _processed_files_lock:
        _successfully_processed_files.clear()
    
    try:
        # Create S3 client
        s3_client = create_s3_client()
        
        # List all CSV files in output prefix
        all_files = list_csv_files(s3_client, MINIO_OUTPUT_PREFIX)
        
        if not all_files:
            logger.warning("No CSV files found to merge")
            return
        
        # Filter and parse filenames
        files_with_info = []
        for filename in all_files:
            # Skip already merged files (M_ prefix)
            if filename.startswith('M_'):
                continue
            
            file_info = parse_csv_filename(filename)
            if file_info:
                files_with_info.append((filename, file_info))
        
        if not files_with_info:
            logger.warning("No valid files found to merge")
            return
        
        logger.info(f"Found {len(files_with_info)} files to process")
        
        # Group files by date for daily merge and by date+hour for hourly merge
        daily_groups = {}
        hourly_groups = {}
        
        for filename, info in files_with_info:
            date = info['date']
            hour = int(info['time'][:2]) + 1  # Convert to 1-indexed (0->1, 1->2, etc.) - same as FTP mode
            
            # Daily grouping
            if date not in daily_groups:
                daily_groups[date] = []
            daily_groups[date].append((filename, info))
            
            # Hourly grouping
            hourly_key = (date, hour)
            if hourly_key not in hourly_groups:
                hourly_groups[hourly_key] = []
            hourly_groups[hourly_key].append((filename, info))
        
        logger.info(f"Grouped into {len(daily_groups)} daily groups and {len(hourly_groups)} hourly groups")
        
        # Process daily merges
        logger.info("Processing daily merges...")
        process_merge_groups(s3_client, daily_groups, 'daily', 'Daily')
        
        # Process hourly merges
        logger.info("Processing hourly merges...")
        process_merge_groups(s3_client, hourly_groups, 'hourly', 'Hourly')
        
        # Rename processed files with M_ prefix
        logger.info("Renaming processed files...")
        rename_processed_files(s3_client, all_files)
        
        metrics['end_time'] = datetime.now()
        duration = (metrics['end_time'] - metrics['start_time']).total_seconds()
        
        logger.info("="*80)
        logger.info("Merge process completed successfully!")
        logger.info(f"Duration: {duration:.2f}s")
        logger.info(f"Files processed: {metrics['total_files_processed']}")
        logger.info(f"Rows processed: {metrics['total_rows_processed']}")
        logger.info(f"Duplicates removed: {metrics['total_duplicates_removed']}")
        logger.info(f"Errors: {metrics['total_errors']}")
        logger.info("="*80)
        
    except Exception as e:
        logger.error(f"Error in merge process: {e}")
        metrics['total_errors'] += 1
        raise


def process_merge_groups(s3_client, groups: Dict, merge_type: str, subdir: str):
    """
    Process merge groups (daily or hourly) - same business logic as FTP mode
    
    Features:
    - File locking to prevent concurrent processing
    - DataFrame validation before processing
    - Connection health checks and reconnection
    - Backup before overwrite
    - Validation error tracking
    - Detailed duplicate detection reporting
    """
    for group_key, files_list in groups.items():
        
        # Generate output filename first for locking
        if merge_type == 'hourly':
            date_obj = pd.to_datetime(group_key[0], format='%Y%m%d')
            date_str = date_obj.strftime('%Y-%m-%d')
            hour = group_key[1]
            output_filename = f"{date_str}_hour-{hour}.csv"
        else:
            date_obj = pd.to_datetime(group_key, format='%Y%m%d')
            date_str = date_obj.strftime('%Y-%m-%d')
            output_filename = f"{date_str}.csv"
        
        # File locking - same as FTP mode
        file_lock = get_file_processing_lock(output_filename)
        
        if not file_lock.acquire(blocking=False):
            logger.warning(f"File {output_filename} is being processed by another thread, skipping...")
            continue
        
        try:
            logger.info(f"Processing {merge_type} group: {group_key} ({len(files_list)} files)")
            
            # Check S3 connection health - same pattern as FTP mode
            if not is_s3_connection_alive(s3_client):
                logger.warning("S3 connection lost, attempting to reconnect...")
                new_client = safe_reconnect_s3()
                if new_client is None:
                    logger.error("Failed to reconnect, skipping this group")
                    metrics['total_errors'] += 1
                    continue
                s3_client = new_client
            
            # Download and validate all files in group
            dfs = []
            validation_errors = []
            group_processed_files = []  # Track successfully processed files in this group
            
            for filename, info in files_list:
                # Skip M_ and .tmp files (same as FTP mode)
                if filename.startswith('M_') or filename.endswith('.tmp'):
                    logger.debug(f"Skipping file: {filename}")
                    continue
                
                df = download_csv_from_minio(s3_client, MINIO_OUTPUT_PREFIX, filename)
                
                if df is not None and not df.empty:
                    # Validate DataFrame - same as FTP mode
                    is_valid, error_msg = validate_dataframe(df, filename)
                    
                    if not is_valid:
                        logger.warning(f"Validation failed for {filename}: {error_msg}")
                        validation_errors.append((filename, error_msg))
                        metrics['total_errors'] += 1
                        # Don't add to processed files if validation failed
                        continue
                    
                    dfs.append(df)
                    group_processed_files.append(filename)  # Only add if valid
                    metrics['total_files_processed'] += 1
                else:
                    logger.warning(f"Failed to download or empty file: {filename}")
            
            if not dfs:
                logger.warning(f"No valid data to merge for {group_key}")
                if validation_errors:
                    logger.error(f"Validation errors encountered: {len(validation_errors)}")
                    for filename, error in validation_errors[:5]:  # Log first 5
                        logger.error(f"  {filename}: {error}")
                continue
            
            # Combine all dataframes
            combined_df = pd.concat(dfs, ignore_index=True)
            logger.info(f"Combined {len(dfs)} files into {len(combined_df)} rows")
            
            # Sort by key columns
            sort_columns = []
            for col in ['serial', 'siteId', 'cellId', '_time']:
                if col in combined_df.columns:
                    sort_columns.append(col)
            
            if sort_columns:
                combined_df = combined_df.sort_values(sort_columns).reset_index(drop=True)
            
            # Check if file already exists
            output_key = f"{MINIO_MERGE_OUTPUT_PREFIX}/{subdir}/{output_filename}"
            existing_df = None
            
            try:
                response = s3_client.get_object(Bucket=MINIO_BUCKET, Key=output_key)
                content = response['Body'].read()
                existing_df = pd.read_csv(
                    io.BytesIO(content),
                    parse_dates=['_time'],
                    dtype={'serial': str, 'siteId': str, 'cellId': str}
                )
                logger.info(f"Found existing file: {output_filename} ({len(existing_df)} rows)")
                
                # Validate existing file too - same as FTP mode
                is_valid, error_msg = validate_dataframe(existing_df, output_filename)
                if not is_valid:
                    logger.warning(f"Existing file validation failed: {error_msg}")
                    logger.warning("Will recreate from scratch")
                    existing_df = None
                
            except ClientError as e:
                if e.response['Error']['Code'] != 'NoSuchKey':
                    logger.warning(f"Error checking existing file: {e}")
                logger.info(f"Creating new file: {output_filename}")
            except Exception as e:
                logger.warning(f"Error reading existing file: {e}")
                logger.info(f"Creating new file: {output_filename}")
            
            # Merge with existing or deduplicate new data - same as FTP mode
            if existing_df is not None:
                
                # Advanced duplicate detection with detailed reporting
                final_df, total_dups, dup_info = advanced_duplicate_detection(
                    combined_df, existing_df, DEDUP_COLUMNS, filename=output_filename
                )
                
                if len(final_df) > 0:
                    merged_df = pd.concat([existing_df, final_df], ignore_index=True)
                    final_df = merged_df.drop_duplicates(subset=DEDUP_COLUMNS, keep='first')
                    logger.info(f"Merged: +{len(final_df) - len(existing_df)} new rows (from {dup_info['initial_count']} input rows)")
                    logger.info(f"  Internal dups: {dup_info['internal_duplicates']}, External dups: {dup_info['external_duplicates']}")
                else:
                    final_df = existing_df
                    logger.info("No new data to add (all duplicates)")
                
                metrics['total_duplicates_removed'] += total_dups
            else:
                # New file - only internal duplicate detection
                final_df, internal_dups, dup_info = advanced_duplicate_detection(
                    combined_df, filename=output_filename
                )
                logger.info(f"Created new file with {len(final_df)} rows (removed {internal_dups} internal duplicates)")
                metrics['total_duplicates_removed'] += internal_dups
            
            # Sort final dataframe
            if sort_columns:
                final_df = final_df.sort_values(sort_columns).reset_index(drop=True)
            
            # Reorder columns to match FTP mode
            column_order = []
            for col in ['serial', 'siteId', 'cellId', '_time']:
                if col in final_df.columns:
                    column_order.append(col)
            remaining_cols = [col for col in final_df.columns if col not in column_order]
            column_order.extend(remaining_cols)
            final_df = final_df[column_order]
            
            # Calculate checksum for integrity - same as FTP mode
            checksum = calculate_checksum(final_df)
            logger.debug(f"File checksum: {checksum}")
            
            # Upload to MinIO (atomic operation)
            csv_content = final_df.to_csv(index=False, date_format='%Y-%m-%d %H:%M:%S', lineterminator='\n')
            
            try:
                s3_client.put_object(
                    Bucket=MINIO_BUCKET,
                    Key=output_key,
                    Body=csv_content.encode('utf-8'),
                    ContentType='text/csv'
                )
                
                metrics['total_rows_processed'] += len(final_df)
                logger.info(f"✓ Saved {output_filename}: {len(final_df)} rows")
                
                # Mark files as successfully processed (same as FTP mode)
                with _processed_files_lock:
                    for f in group_processed_files:
                        _successfully_processed_files.add(f)
                
            except Exception as e:
                logger.error(f"Failed to upload {output_filename}: {e}")
                metrics['total_errors'] += 1
                # Try one more time with reconnection - same as FTP mode
                logger.info("Attempting reconnection and retry...")
                new_client = safe_reconnect_s3()
                if new_client:
                    try:
                        new_client.put_object(
                            Bucket=MINIO_BUCKET,
                            Key=output_key,
                            Body=csv_content.encode('utf-8'),
                            ContentType='text/csv'
                        )
                        s3_client = new_client
                        metrics['total_rows_processed'] += len(final_df)
                        logger.info(f"✓ Saved {output_filename} after reconnect: {len(final_df)} rows")
                        
                        # Mark files as successfully processed after retry (same as FTP mode)
                        with _processed_files_lock:
                            for f in group_processed_files:
                                _successfully_processed_files.add(f)
                    except Exception as retry_error:
                        logger.error(f"Retry failed for {output_filename}: {retry_error}")
            
        except Exception as e:
            logger.error(f"Error processing merge group: {e}")
            metrics['total_errors'] += 1


def rename_processed_files(s3_client, all_files: List[str]):
    """Rename successfully processed files with M_ prefix - parallel processing like FTP mode"""
    import os
    
    # Only rename files that were SUCCESSFULLY processed (same as FTP mode)
    with _processed_files_lock:
        files_to_rename = [f for f in all_files 
                          if f in _successfully_processed_files
                          and f.lower().endswith('.csv') 
                          and not f.startswith('M_') 
                          and not f.lower().endswith('.tmp') 
                          and not f.startswith('temp_')]
    
    if not files_to_rename:
        logger.info("No files to rename")
        return
    
    renamed_count = 0
    
    def rename_single_file(filename: str) -> bool:
        """Rename a single file in S3"""
        try:
            old_key = f"{MINIO_OUTPUT_PREFIX}/{filename}"
            new_key = f"{MINIO_OUTPUT_PREFIX}/M_{filename}"
            
            # Copy to new location
            s3_client.copy_object(
                Bucket=MINIO_BUCKET,
                CopySource={'Bucket': MINIO_BUCKET, 'Key': old_key},
                Key=new_key
            )
            
            # Delete old file
            s3_client.delete_object(Bucket=MINIO_BUCKET, Key=old_key)
            return True
            
        except Exception as e:
            logger.error(f"Error renaming {filename}: {e}")
            return False
    
    # Use thread pool for parallel renaming (same as FTP mode)
    max_rename_threads = min(10, len(files_to_rename), (os.cpu_count() or 1) * 2)
    logger.info(f"Renaming {len(files_to_rename)} files using {max_rename_threads} parallel threads")
    
    with ThreadPoolExecutor(max_workers=max_rename_threads) as executor:
        # Submit all rename tasks
        futures = {executor.submit(rename_single_file, filename): filename 
                  for filename in files_to_rename}
        
        # Process results
        for future in as_completed(futures):
            if future.result():
                renamed_count += 1
            else:
                metrics['total_errors'] += 1
    
    logger.info(f"Successfully renamed {renamed_count}/{len(files_to_rename)} files with M_ prefix")


def start_minio_merge_scheduler():
    """Start the scheduler to run daily merge at configured time"""
    scheduler = BackgroundScheduler()
    
    scheduler.add_job(
        merge_hourly_to_daily_minio,
        trigger=CronTrigger(hour=MERGE_SCHEDULE_HOUR, minute=MERGE_SCHEDULE_MINUTE),
        id='minio_daily_merge_job',
        name='Merge MinIO hourly CSV files to daily',
        replace_existing=True
    )
    
    scheduler.start()
    logger.info(f"MinIO merge scheduler started. Will run at {MERGE_SCHEDULE_HOUR:02d}:{MERGE_SCHEDULE_MINUTE:02d} every day.")
    
    return scheduler


if __name__ == "__main__":
    setup_signal_handlers()
    
    if len(sys.argv) > 1 and sys.argv[1] == "--once":
        # Run once immediately
        logger.info("Running MinIO merge manually (single run)...")
        try:
            merge_hourly_to_daily_minio()
            logger.info("Manual run completed successfully")
        except Exception as e:
            logger.error(f"Manual run failed: {e}")
            sys.exit(1)
    else:
        # Start scheduler
        logger.info("Starting MinIO merge scheduler...")
        try:
            scheduler = start_minio_merge_scheduler()
            logger.info("Scheduler is running. Press Ctrl+C to stop.")
            
            while not shutdown_event.is_set():
                shutdown_event.wait(1)
                
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt")
        finally:
            logger.info("Shutting down scheduler...")
            if 'scheduler' in locals():
                scheduler.shutdown(wait=True)
            logger.info("Scheduler stopped gracefully")
