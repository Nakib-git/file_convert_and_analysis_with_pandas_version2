"""
MinIO Daily Merge Scheduler Runner
Runs the MinIO merge scheduler to combine hourly CSV files into daily and hourly aggregates
"""

import sys
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent))

from services.minio_daily_merge_scheduler import merge_hourly_to_daily_minio, start_minio_merge_scheduler, shutdown_event, logger

if __name__ == "__main__":
    import signal
    
    print("="*80)
    print("MinIO Daily Merge Scheduler")
    print("="*80)
    print("Usage:")
    print("  python run_minio_merge.py           # Start scheduler (runs at 2 AM daily)")
    print("  python run_minio_merge.py --once    # Run merge immediately")
    print("="*80)
    
    if len(sys.argv) > 1 and sys.argv[1] == "--once":
        # Run once immediately
        logger.info("Running MinIO merge immediately...")
        try:
            merge_hourly_to_daily_minio()
            logger.info("Merge completed successfully!")
            sys.exit(0)
        except KeyboardInterrupt:
            logger.info("Merge interrupted by user")
            sys.exit(1)
        except Exception as e:
            logger.error(f"Merge failed: {e}")
            sys.exit(1)
    else:
        # Start scheduler
        logger.info("Starting MinIO merge scheduler...")
        logger.info("Scheduler will run daily merge at 2:00 AM")
        logger.info("Press Ctrl+C to stop")
        
        try:
            scheduler = start_minio_merge_scheduler()
            
            # Keep running until interrupted
            while not shutdown_event.is_set():
                shutdown_event.wait(1)
                
        except KeyboardInterrupt:
            logger.info("\nShutdown requested by user")
        finally:
            logger.info("Shutting down...")
            try:
                if 'scheduler' in locals():
                    scheduler.shutdown(wait=True)
            except Exception as e:
                logger.error(f"Error during shutdown: {e}")
            
            logger.info("Shutdown complete")
