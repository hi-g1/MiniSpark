import math
import logging
import tempfile
import os

class RDD:
    """RDD 기본 클래스"""
    def __init__(self, context, parent=None):
        self.context = context
        self.parent = parent
        self._partitions = None
        self._is_cached = False
        self.num_partitions = parent.num_partitions if parent else 0

    def map(self, f):
        """각 요소에 함수를 적용하는 변환 연산"""
        return MappedRDD(self, f)
    
    def filter(self, f):
        """조건에 맞는 요소만 선택하는 변환 연산"""
        return FilteredRDD(self, f)

    def cache(self):
        """RDD를 메모리에 캐시"""
        self._is_cached = True
        return self

    def persist(self):
        """중간 결과를 디스크에 저장하는 RDD 생성"""
        return PersistedRDD(self)

    def collect(self):
        """모든 파티션의 데이터를 수집하여 리스트로 반환"""
        logging.info("[ACTION] Collect 시작")
        self.context.run_job(self, "Collect")
        return [item for partition in self._partitions for item in partition]

    def count(self):
        """전체 요소 개수를 반환"""
        logging.info("[ACTION] Count 시작")
        self.context.run_job(self, "Count")
        return sum(len(p) for p in self._partitions)

    def compute(self, partition_index):
        """특정 파티션을 계산하고 캐시 관리"""
        if self._is_cached and self._partitions and self._partitions[partition_index] is not None:
            logging.info(f"[{self.__class__.__name__}] Partition {partition_index} 캐시된 데이터 사용")
            return self._partitions[partition_index]
        
        computed_partition = self._compute_partition(partition_index)
        
        if self._is_cached:
            if not self._partitions:
                self._partitions = [None] * self.num_partitions
            logging.info(f"[{self.__class__.__name__}] Partition-{partition_index} 결과 캐싱")
            self._partitions[partition_index] = computed_partition
        
        return computed_partition

    def _compute_partition(self, partition_index):
        """파티션별 계산 로직"""
        raise NotImplementedError

    def _test_corrupt_partition(self, partition_index):
        """테스트용"""
        if self._partitions:
            logging.warning(f"[시뮬레이션] [{self.__class__.__name__}] Partition {partition_index} 캐시 강제 삭제")
            self._partitions[partition_index] = None


class TextFileRDD(RDD):
    """데이터 로드 및 분할 RDD"""
    
    def __init__(self, context, file_path, num_partitions):
        super().__init__(context)
        self.file_path = file_path
        self.num_partitions = num_partitions
        with open(self.file_path, 'r') as f:
            self.lines = [line.strip() for line in f.readlines()]
        self.partition_size = math.ceil(len(self.lines) / num_partitions)

    def _compute_partition(self, partition_index):
        logging.info(f"[TextFileRDD] Partition {partition_index} 파일 읽기")
        start = partition_index * self.partition_size
        end = start + self.partition_size
        return self.lines[start:end]


class MappedRDD(RDD):
    """Map 변환 RDD"""
    
    def __init__(self, parent, transform_func):
        super().__init__(parent.context, parent)
        self.transform_func = transform_func

    def _compute_partition(self, partition_index):
        parent_partition = self.parent.compute(partition_index)
        logging.info(f"[MappedRDD] Partition {partition_index} Map 연산 수행")
        return [self.transform_func(x) for x in parent_partition]


class FilteredRDD(RDD):
    """Filter 변환 RDD"""
    
    def __init__(self, parent, transform_func):
        super().__init__(parent.context, parent)
        self.transform_func = transform_func

    def _compute_partition(self, partition_index):
        parent_partition = self.parent.compute(partition_index)
        logging.info(f"[FilteredRDD] Partition {partition_index} Filter 연산 수행")
        return [x for x in parent_partition if self.transform_func(x)]
    

class PersistedRDD(RDD):
    """중간 결과 저장 및 로드"""
    
    def __init__(self, parent):
        super().__init__(parent.context, parent)
        self.num_partitions = 1
        self._persisted_path = None

    def persist_and_get_path(self):
        if self._persisted_path:
            return self._persisted_path

        fd, path = tempfile.mkstemp(prefix="minispark_temp", text=True)
        os.close(fd)
        
        parent_data = self.parent.collect()
        with open(path, 'w') as f:
            for item in parent_data:
                f.write(str(item) + '\n')
        
        self._persisted_path = path
        self.context.add_temp_file(path)
        return self._persisted_path

    def _compute_partition(self, partition_index):
        with open(self._persisted_path, 'r') as f:
            return [line.strip() for line in f.readlines()]