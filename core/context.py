import logging
import os
from .rdd import TextFileRDD

class MiniSparkContext:
    """RDD 생성과 작업 실행 관리"""
    def __init__(self, app_name="MiniSparkContext"):
        self.app_name = app_name
        self._temp_files = set()
        logging.info(f"MiniSparkContext 시작")

    def textFile(self, file_path, num_partitions=2):
        """데이터 로더 RDD 생성"""
        return TextFileRDD(self, file_path, num_partitions)
    
    def run_job(self, final_rdd, job_name):
        """작업 스케줄러 및 실행"""
        logging.info(f"[Scheduler] '{job_name}' 작업 시작. 총 {final_rdd.num_partitions}개의 파티션")

        partitions_data = []
        for i in range(final_rdd.num_partitions):
            logging.info(f"Partition {i} started.")
            partition = final_rdd.compute(i)
            partitions_data.append(partition)

        final_rdd._partitions = partitions_data
        logging.info(f"[Scheduler] '{job_name}' 작업 완료")

    def add_temp_file(self, path):
        self._temp_files.add(path)

    def cleanup(self):
        for path in self._temp_files:
            os.remove(path)
        self._temp_files.clear()

    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.cleanup()