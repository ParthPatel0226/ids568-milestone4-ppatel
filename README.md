# ids568-milestone4-ppatel

# IDS 568 - Milestone 4: Distributed & Streaming Pipeline

**Author:** Parth Patel | NetID: ppatel
**Course:** IDS 568 - MLOps (Module 5)

---

## Overview

Distributed feature engineering pipeline using PySpark with an optional
streaming bonus using Python in-memory queues.

**Stack:** PySpark 3.5.0 | pandas 2.2.0 | Python 3.11 | NumPy

---

## Repository Structure
```
ids568-milestone4-ppatel/
|-- pipeline.py           # Local (pandas) vs distributed (PySpark) benchmark
|-- generate_data.py      # Synthetic 10M row dataset generator
|-- producer.py           # Streaming event producer (4 load phases)
|-- consumer.py           # Streaming consumer with tumbling windows
|-- REPORT.md             # Performance analysis and architecture evaluation
|-- STREAMING_REPORT.md   # Streaming latency metrics and failure analysis
?-- requirements.txt      # Pinned dependencies
```

---

## Setup Instructions

### 1. Prerequisites

- Python 3.11
- Java 11 (required for PySpark)
```cmd
java -version
```

### 2. Create Virtual Environment
```cmd
py -3.11 -m venv venv311
venv311\Scripts\activate
```

### 3. Install Dependencies
```cmd
pip install -r requirements.txt
```

---

## How to Run

### Generate Synthetic Data
```cmd
# Small test (1,000 rows)
python generate_data.py --rows 1000 --output data/

# Full benchmark (10M rows)
python generate_data.py --rows 10000000 --output data/ --seed 42
```

### Run Pipeline
```cmd
# Both local and distributed
python pipeline.py --input data/synthetic.csv --output output/ --mode both

# Local only (pandas)
python pipeline.py --input data/synthetic.csv --output output/ --mode local

# Distributed only (PySpark)
python pipeline.py --input data/synthetic.csv --output output/ --mode distributed
```

### Run Streaming Pipeline
```cmd
python consumer.py
```

---

## Benchmark Results (10M rows)

| Mode | Runtime | Rows | Memory |
|---|---|---|---|
| Local (pandas) | 66.26s | 10,000,000 | 2,139 MB |
| Distributed (PySpark) | 247.29s | 10,000,000 | ~512 MB/executor |
| Speedup | 0.27x | - | - |

---

## Streaming Results

| Metric | Value |
|---|---|
| Total Events Consumed | 40,707 |
| Windows Processed | 11 |
| p50 Latency | 0.00 ms |
| p95 Latency | 0.00 ms |
| p99 Latency | 0.34 ms |
| Max Latency | 505.87 ms |

---

## Reproducibility

All results are reproducible using seed=42:
```cmd
python generate_data.py --rows 10000000 --output data/ --seed 42
python pipeline.py --input data/synthetic.csv --output output/ --mode both
python consumer.py
```

---

## Architecture

### Distributed Pipeline
```
generate_data.py (seed=42)
        |
        v
pipeline.py
   |-- LOCAL:  pandas transformations  --> output/local_output.csv
   ?-- SPARK:  PySpark local[*]        --> output/spark_sample.csv
```

### Streaming Pipeline
```
producer.py (4 phases: low/medium/burst/cooldown)
        |
        v
Python Queue (maxsize=50,000) -- backpressure via queue.Full
        |
        v
consumer.py (5s tumbling windows) --> p50/p95/p99 metrics
```

---

## DAG Idempotency & Reproducibility Guarantees

- Seeded RNG (seed=42) ensures identical data on every run
- PySpark uses fixed random_state and deterministic transformations
- Same input always produces identical feature-engineered output

---

## Operational Notes

### When to Use Distributed Processing
- Dataset exceeds single-machine RAM (>8-16 GB)
- True multi-node cluster available
- Operations require cross-partition shuffles

### Retry & Failure Handling
- PySpark: Automatic task retry via RDD lineage
- Streaming: Consumer restarts drain remaining queue events
- See REPORT.md and STREAMING_REPORT.md for full analysis
