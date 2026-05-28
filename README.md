# spark-etl-pipeline

End-to-end **PySpark ETL pipeline** that ingests raw event data from AWS S3 or local storage, applies modular transformations, and writes clean, partitioned Parquet output.

## Architecture

```
S3 / Local CSV/JSON
        |
    [Extract]  — schema enforcement, format detection
        |
   [Transform] — null cleaning, normalization, business rules, deduplication
        |
     [Load]    — partitioned Parquet (year/month/day)
```

## Features

- Pluggable data sources (CSV, JSON, Parquet) via `config.yaml`
- - Schema-enforced ingestion using PySpark `StructType`
  - - Modular transformations: null cleanup, column normalization, currency conversion, event categorization
    - - Window-function-based deduplication
      - - Snappy-compressed, partitioned Parquet output
        - - Structured logging throughout
         
          - ## Project Structure
         
          - ```
            spark-etl-pipeline/
            ├── pipeline.py          # Main ETL orchestrator
            ├── transformations.py   # Reusable transformation functions
            ├── config/
            │   └── config.yaml      # Source/sink configuration
            └── requirements.txt
            ```

            ## Quick Start

            ```bash
            pip install -r requirements.txt
            python pipeline.py
            ```

            ## Configuration

            Edit `config/config.yaml` to point to your data:

            ```yaml
            app:
              name: spark-etl-pipeline

            source:
              format: csv          # csv | json | parquet
              path: s3://your-bucket/raw/events/

            sink:
              path: s3://your-bucket/processed/events/
              mode: overwrite
              partition_by: [year, month, day]
            ```

            ## Tech Stack

            `PySpark 3.5` · `AWS S3 (boto3)` · `PyYAML` · `pytest`
