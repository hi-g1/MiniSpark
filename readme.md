# Spark Implementation Project

Spark의 핵심 메커니즘인 **RDD**, **Lazy Evaluation**, **Fault Tolerance**를 파이썬으로 구현

## 프로젝트 구조

```text
.
├── core/
|   |── context.py
|   └── rdd.py 
├── data/
│   └── log.txt
├── demo1_lazy_evaluation.py
├── demo2_fault_tolerance.py
└── README.md

```

## 데이터 준비
* data/ 폴더 내에 log.txt가 있는지 확인

## 실행 방법

### 1. Lazy Evaluation Demo
```bash
python3 demo1_lazy_evaluation.py
```

### 2. Fault Tolerance Demo

```bash
python3 demo2_fault_tolerance.py
```