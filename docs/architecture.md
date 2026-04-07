# Architecture: Sud Data Pipeline

## Overview

This document describes the design decisions, data flow, and platform strategy
for the `sud-data-pipeline` project — a production-grade data engineering framework
for healthcare and enterprise data on Snowflake.

---

## Data Flow

```
External Sources
      │
      ├── FHIR R4 APIs (Patient, Claim, Coverage, Condition)
      ├── Kafka Topics (Confluent Cloud — streaming events)
      ├── CMS / Medicare feeds (batch files via S3)
      └── Partner APIs (Redshift, REST)
      │
      ▼
┌─────────────────────────────┐
│   STAGING Layer (Snowflake) │  ← Raw, deduplicated, minimally transformed
│   FHIR_CLAIM_RAW            │
│   MEMBER_EVENTS             │
│   PROVIDER_FEED             │
└────────────┬────────────────┘
             │
             ▼
┌─────────────────────────────┐
│ INTEGRATION Layer           │  ← Business rules, HCC enrichment, joins
│   CLAIMS_FACT               │
│   DIM_MEMBER                │
│   DIM_PROVIDER              │
└────────────┬────────────────┘
             │
             ▼
┌─────────────────────────────┐
│ ACCESS Layer                │  ← Composite, analytics-ready tables
│   RISK_ADJUSTMENT_SUMMARY   │
│   V_RISK_ADJUSTED_CLAIMS    │
│   V_MEMBER_360              │
└────────────┬────────────────┘
             │
             ▼
┌─────────────────────────────┐
│ AI / RAG Layer              │  ← Embeddings + Cortex LLM inference
│   AI.DOCUMENT_EMBEDDINGS    │
│   AI.DOCUMENT_SOURCES       │
└─────────────────────────────┘
```

---

## Key Design Decisions

### 1. Key-Pair Authentication (No Password Auth)
All Snowflake connections use RSA key-pair authentication. This eliminates password
rotation risk and aligns with enterprise security policy (SSO/MFA for human users,
key-pair for service accounts).

### 2. Watermark-Based Incremental Loads
FHIR and claims pipelines use `_lastUpdated` timestamps stored in a `PIPELINE_AUDIT.FHIR_WATERMARKS`
table. This avoids full table scans and keeps pipeline run times predictable.

### 3. MERGE (Upsert) Over INSERT + DELETE
All fact table loads use Snowflake MERGE statements. This handles late-arriving data,
claim amendments, and status updates without duplicating records or requiring manual cleanup.

### 4. Dead-Letter Queue (DLQ) for Kafka
Malformed or schema-invalid Kafka messages are routed to a `{topic}_dlq` topic instead
of failing the entire batch. A separate monitoring job inspects DLQ volume and alerts
on anomalies.

### 5. Temporary Tables for Multi-Step Transforms
Complex transformations (e.g. claims enrichment) use Snowflake TEMPORARY TABLEs scoped
to the session. This avoids polluting permanent schemas with intermediate data and
ensures automatic cleanup on session close.

### 6. Warehouse Segregation
| Warehouse       | Size | Purpose                          |
|-----------------|------|----------------------------------|
| `PIPELINE_WH`   | XS   | General ingestion, FHIR loads    |
| `CLAIMS_WH`     | S    | Medicare/Medicaid ETL            |
| `CORTEX_WH`     | M    | Cortex embedding + LLM inference |
| `REPORTING_WH`  | XS   | Analytics / BI queries           |

Each warehouse auto-suspends after 60 seconds of inactivity to minimize compute cost.

### 7. Snowflake Cortex for AI (No External LLM APIs)
RAG embeddings and LLM completions run entirely inside Snowflake via Cortex.
This eliminates data egress, simplifies security review, and keeps PHI/PII within
the Snowflake trust boundary — critical for CMS and HIPAA compliance.

---

## HCC Risk Adjustment Pipeline

```
FHIR Claim (raw)
     │
     ├── Extract diagnosis codes (ICD-10)
     │
     ├── Join → REFERENCE.ICD_HCC_CROSSWALK (CMS-HCC V28 model)
     │
     ├── Compute RAF (Risk Adjustment Factor) per member
     │
     └── Load → ACCESS.RISK_ADJUSTMENT_SUMMARY
                    (feeds Risk Adjustment Calculator downstream)
```

The RAF score aggregation follows CMS-HCC V28 methodology:
- Community, Institutional, and New Enrollee model segments
- Interaction factors (diabetes + CHF, etc.)
- Demographic factors (age, gender, Medicaid dual-eligibility)

---

## Security & Compliance

- **Authentication**: RSA key-pair, no passwords stored
- **RBAC**: Separate roles per environment (DEV / STAGING / PROD)
- **Audit**: All pipeline runs logged to `PIPELINE_AUDIT` schema
- **PHI**: No PHI written to logs; raw JSON stored in Snowflake only
- **Network**: Private endpoint / Transit Gateway in production (Confluent Cloud TGW)
- **PADU**: All datasets registered; data access follows governance approval workflow

---

## Monitoring & Observability

- **Structured JSON logs** → Splunk / Datadog ingest
- **DQ results** → `PIPELINE_AUDIT.DQ_RESULTS` table (queryable in Snowflake)
- **Kafka consumer lag** → Confluent Cloud metrics + alerting
- **Snowflake credit usage** → `ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY` dashboards
- **Pipeline run metadata** → `PIPELINE_AUDIT.PIPELINE_RUNS` (start, end, rows, status)
