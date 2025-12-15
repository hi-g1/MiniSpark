from core import MiniSparkContext

with MiniSparkContext("FaultToleranceDemo") as msc:
    lines = msc.textFile("data/logs.txt", num_partitions=4)
    errors = lines.filter(lambda line: "[ERROR]" in line).cache()
    
    result = errors.collect()
    print(f"\n[RESULT] First collect: {len(result)} errors cached")
    
    cached_results = errors.map(lambda e: f"[CACHED] {e}").collect()
    print(f"[RESULT] Using cache: {len(cached_results)} items processed")
    
    errors._test_corrupt_partition(partition_index=2)
    print(f"[RESULT] Partition-2 cache corrupted")
    
    final_results = errors.map(lambda e: f"[RECOVERED] {e}").collect()
    print(f"[RESULT] Auto-recovery completed: {len(final_results)} items")