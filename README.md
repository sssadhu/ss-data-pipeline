# Sud Data Pipeline

A production-grade data engineering framework for ingesting, transforming, and loading healthcare and enterprise data into Snowflake. Built with scalability, observability, and data quality in mind.

## Stack

| Layer | Technology |
|-------|-----------|
| Ingestion | Python, Kafka (Confluent Cloud), REST APIs |
| Storage | Snowflake (multi-cluster, multi-warehouse) |
| Transformation | DBT, Snowflake Tasks |
| Orchestration | Apache Airflow |
| Observability | DataHub, custom logging |
| AI/LLM | Snowflake Cortex (summarization, RAG) |

## Project Structure

```
sud-data-pipeline/
├── pipelines/
│   ├── kafka_consumer.py          # Confluent Kafka → Snowflake streaming
│   ├── snowflake_loader.py        # Bulk + incremental Snowflake loader
│   ├── fhir_ingestion.py          # FHIR R4 API → Snowflake pipeline
│   └── claims_pipeline.py         # Medicare/Medicaid claims ETL
├── utils/
│   ├── snowflake_connector.py     # Snowflake connection manager
│   ├── data_quality.py            # Row count, null checks, schema validation
│   └── logger.py                  # Structured JSON logging
├── config/
│   └── pipeline_config.yaml       # Environment configs
├── tests/
│   └── test_pipelines.py          # Unit tests
└── docs/
    └── architecture.md            # Architecture decisions
```

## Pipelines

### 1. Kafka → Snowflake Streaming (`kafka_consumer.py`)
Consumes messages from Confluent Cloud Kafka topics and loads them into Snowflake staging tables in near real-time. Supports schema evolution and dead-letter queue (DLQ) handling.

### 2. FHIR Ingestion (`fhir_ingestion.py`)
Pulls FHIR R4 resources (Patient, Claim, Coverage, Observation) from healthcare APIs and normalizes them into Snowflake. Supports incremental loads using `_lastUpdated` filters.

### 3. Claims ETL (`claims_pipeline.py`)
Processes Medicare and Medicaid claims data — applies business rules, deduplication, and loads into the integration layer for downstream Risk Adjustment and HCC scoring.

### 4. Snowflake Loader (`snowflake_loader.py`)
Generic bulk loader supporting COPY INTO from S3/GCS staging, merge (upsert) patterns, and incremental watermark-based loads.

## Getting Started

```bash
# Install dependencies
pip install -r requirements.txt

# Set environment variables
export SNOWFLAKE_ACCOUNT=your_account
export SNOWFLAKE_USER=your_user
export SNOWFLAKE_PRIVATE_KEY_PATH=/path/to/rsa_key.p8
export KAFKA_BOOTSTRAP_SERVERS=your_confluent_bootstrap
export KAFKA_API_KEY=your_key
export KAFKA_API_SECRET=your_secret

# Run a pipeline
python pipelines/kafka_consumer.py --topic claims_raw --target-table CLAIMS_STAGING

# Run tests
pytest tests/
```

## Configuration

Edit `config/pipeline_config.yaml` to set warehouse sizes, batch sizes, retry logic, and environment-specific settings.

## Data Quality

All pipelines run automated quality checks post-load:
- Row count reconciliation (source vs target)
- Null checks on primary/foreign keys
- Schema drift detection
- Duplicate detection

## Architecture

See `docs/architecture.md` for design decisions, data flow diagrams, and Snowflake platform strategy.
