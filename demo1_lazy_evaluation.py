from core import MiniSparkContext

with MiniSparkContext("LazyEvaluationDemo") as msc:
    lines = msc.textFile("data/logs.txt", num_partitions=4)
    errors = lines.filter(lambda line: "[ERROR]" in line)
    messages = errors.map(lambda error: error.split(" - ")[1])
    
    error_count = messages.count()
    print(f"\n[RESULT] Total error count: {error_count}")
    
    error_messages = messages.collect()
    print(f"[RESULT] Collected {len(error_messages)} error messages")
    print(f"[RESULT] First 5 messages:")
    for msg in error_messages[:5]:
        print(f"  - {msg}")
    if len(error_messages) > 5:
        print(f"  ... and {len(error_messages) - 5} more")