# Architecture

## Overview

```mermaid
flowchart LR
    API["MoSPI eSankhyiki API<br/>GET /api/iip/getIIPData"] -->|"requests + retries<br/>page/limit=200"| D1
    subgraph Airflow["Apache Airflow 2.10 (LocalExecutor)"]
        D1["DAG 1<br/>iip_api_ingestion"]
        D2["DAG 2<br/>iip_raw_to_silver"]
        D3["DAG 3<br/>iip_silver_to_gold"]
    end
    D1 -->|"original JSON<br/>+ _metadata.json"| RAW[("MinIO<br/>iip-data-lake/raw")]
    D1 -. "Dataset: raw" .-> D2
    RAW --> D2
    D2 -->|"UPSERT"| SILVER[("PostgreSQL<br/>iip_warehouse.silver")]
    D2 -. "Dataset: silver" .-> D3
    SILVER --> D3
    D3 -->|"SQL, one transaction"| GOLD[("PostgreSQL<br/>iip_warehouse.gold")]
    GOLD -->|"read-only user"| MB["Metabase<br/>Dashboard"]
```

## Medallion layers

| Layer | Where | Content | Rules |
|---|---|---|---|
| **Bronze / Raw** | MinIO `s3://iip-data-lake/raw/iip/` | Original API responses, byte-for-byte, + `_metadata.json` per request | Immutable (never overwritten), timestamped folders, partitioned by frequency/year/month |
| **Silver** | PostgreSQL `iip_warehouse.silver` | Typed, validated, de-duplicated records (`iip_monthly`, `iip_annual`) + audit tables | Natural-key UNIQUE constraints, idempotent UPSERT, full lineage columns |
| **Gold** | PostgreSQL `iip_warehouse.gold` | Analytics tables: monthly/annual summaries, sectors, categories, KPIs, date dimensions | Rebuilt from silver in `gold_stage`, published atomically |

## Containers (docker-compose.yml)

```mermaid
flowchart TB
    subgraph net["Docker network: iip-net"]
        init["airflow-init<br/>(one-off: db migrate, admin user,<br/>bucket + warehouse DDL)"]
        web["airflow-webserver :8080"]
        sch["airflow-scheduler<br/>(runs the tasks)"]
        apg[("airflow-postgres<br/>Airflow metadata")]
        wpg[("warehouse-postgres :5433<br/>iip_warehouse")]
        minio[("minio :9000 API / :9001 console")]
    end
    init --> apg & wpg & minio
    web --> apg
    sch --> apg & wpg & minio
```

The Airflow metadata database and the data warehouse are **separate PostgreSQL
containers**: Airflow's internal tables never mix with analytical data.

## Why each technology

| Technology | Role | Why |
|---|---|---|
| Python + requests | API client | Simple, explicit control of retries, pagination and error handling |
| MinIO | Data lake (raw) | S3-compatible object storage you can run locally; same API as AWS S3 |
| PostgreSQL 16 | Warehouse (silver/gold) | Reliable SQL engine; window functions for growth rates; `UNIQUE NULLS NOT DISTINCT` for natural keys |
| pandas | Silver cleaning / de-duplication | Convenient table operations in Python |
| SQL | Gold aggregations | Set-based, transparent, easy to verify |
| Apache Airflow | Orchestration | Scheduling, retries, dependency management, logs and a UI |
| Docker Compose | Infrastructure | Whole stack starts with one command, identical on every machine |
| Metabase | Visualisation | Open-source BI; reads gold/silver with a read-only login; dashboard is created by `scripts/setup_metabase.py` (dashboards as code) |

## Key design decisions

1. **One API request per partition** (one month / one financial year). Each raw folder
   maps 1:1 to an API request, so it is easy to find, re-ingest or audit one period.
2. **Incremental ingestion with revision handling.** Default mode re-fetches the last 6
   months (MoSPI revises recent IIP releases). If a response is byte-identical to the
   previous ingestion (SHA-256), it is not stored again (`SKIPPED_UNCHANGED`).
3. **Completion marker.** `_metadata.json` is written *after* all response pages, so DAG 2
   never reads a half-written folder.
4. **Staging between tasks.** Intermediate results go to `s3://iip-data-lake/staging/<pipeline>/<run_id>/`
   (XCom only carries small summaries). They are deleted after a successful run and kept
   for debugging after a failure.
5. **Newest ingestion wins.** The silver UPSERT only replaces a row if the incoming
   ingestion is newer, so re-processing an old raw folder can never overwrite revised data.
6. **Atomic gold refresh.** `gold_stage` → `gold` in one transaction.
7. **Mock mode is quarantined.** `IIP_USE_MOCK=true` writes to `raw/iip_mock/`, tags rows with
   `source_system = SYNTHETIC_MOCK`, and gold is built only from the active source system.

## DAG dependency mechanism

Airflow **Datasets**: DAG 1's `end_pipeline` task declares the outlet
`s3://iip-data-lake/raw/iip`; DAG 2 is scheduled on that Dataset. DAG 2's `end_pipeline`
publishes `postgres://warehouse/iip_warehouse/silver`, which schedules DAG 3. A Dataset
event is only emitted when the producing task **succeeds**, so a failed or partial
upstream run never triggers downstream processing.
