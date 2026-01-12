# Quick Troubleshooting Guide - MinIO Watcher Stall

## Symptoms
- ✗ Processing stops after ~430 files
- ✗ No progress for 60+ seconds
- ✗ `MINIO_MAX_WORKERS` and `MINIO_BATCH_SIZE` changes don't help
- ✗ Log messages show files stuck in queue

## Solution Applied
See `MINIO_STALL_FIX.md` for detailed explanation. Key changes:
1. Eliminated lock deadlock in `_process_chunk_continuously()`
2. Moved I/O operations outside of locks
3. Reduced connection pool sizes to prevent exhaustion
4. More aggressive stall detection (60s instead of 120s)

## Quick Verification

```bash
# 1. Verify changes are applied
grep "timeout=5" services/minio_file_watcher.py  # Should show result with 5s timeout

# 2. Check .env settings
echo "Current settings:"
grep MINIO_MAX_WORKERS .env
grep MINIO_BATCH_SIZE .env

# Expected output:
# MINIO_MAX_WORKERS=8
# MINIO_BATCH_SIZE=500

# 3. Run test
python run_minio_watcher.py > /tmp/test.log 2>&1 &
PID=$!
sleep 10
tail -50 /tmp/test.log | grep -E "Chunk|Processing|active|STALL|COMPLETE"
```

## Expected Output After Fix
```
💓 100/500 | 8 active, 92 pending | 10.0/s
💓 200/500 | 8 active, 92 pending | 10.0/s
💓 300/500 | 8 active, 92 pending | 10.0/s
💓 400/500 | 8 active, 92 pending | 10.0/s  ← Should continue past 430!
💓 500/500 | 0 active, 0 pending | 10.0/s
✅ Chunk complete: 500 processed, 0 failed
```

## If Problem Persists

### Step 1: Check Network
```bash
ping -c 5 192.168.68.52
curl -I http://192.168.68.52:9000/minio/health/live
```

### Step 2: Reduce Load Further
```env
# In .env, try:
MINIO_MAX_WORKERS=4
MINIO_BATCH_SIZE=250
HTTP_BROWSER_MAX_WORKERS=2
```

### Step 3: Check MinIO Logs
```bash
# On MinIO server:
docker logs minio-container | tail -100 | grep -i error
```

### Step 4: Verify No File Corruption
```bash
# Check for stuck files in lock directory:
ls -la locks/
ls -la processed_files.json
```

## Performance Tuning

| Scenario | MINIO_MAX_WORKERS | MINIO_BATCH_SIZE | Notes |
|----------|-------------------|------------------|-------|
| Slow Network | 4 | 250 | Very conservative, guaranteed stable |
| Normal Network | 8 | 500 | Default (applied) |
| Fast Network | 12 | 1000 | Only if network stable |
| Very Fast | 16 | 2000 | High risk, monitor closely |

## Key Metrics to Monitor

Check these lines in logs after running for 5+ minutes:

```
✓ Time to 100 files: ~10s (= 10 files/sec)
✓ Time to 500 files: ~50s (maintains 10 files/sec)
✓ After 430 files: Should continue without pause
✓ No "STALL DETECTED" or "TIMEOUT" after initial scan
✓ No "CANCELLING" messages (indicates files getting killed)
```

## Rollback (If Needed)

Original values:
```env
MINIO_MAX_WORKERS=10
MINIO_BATCH_SIZE=100
```

But we recommend keeping the new settings - they're more stable.
