# 📄 Hive Partition Handling

This page explains how day-wise Hive partitions in GCS are mapped into BigQuery and how will the pipeline handles late-arriving data, backfills, and partition refreshes.

## 🔷 1. GCS Hive Folder Structure

The Partition Mover organizes Datastream AVRO files into Hive-style folders:

```bash
gs://<bucket_name>/hive/<destination_prefix>/<schema_table>/ingested_date=YYYY-MM-DD/<file>.avro
```

This structure allows BigQuery to automatically interpret ingested_date as a partition key.

Example:

```bash
gs://<gcs_bucket>/hive/wholesale/dbo_txfooter/ingested_date=2025-11-17/part-000.avro
```

## 🔷 2. Why Hive Partitioning?

Hive-style folder prefixes make partitioning work even for external tables:

✔ Automatic detection of new partitions
✔ Efficient BigQuery queries
✔ Easy late data handling
✔ Simple backfill management

## 🔷 3. Approach Options

There are two architectural approaches to choose from, and we need to determine which one best fits our requirements.

🟦 Option A — Hive-Partitioned External Table

Here BigQuery reads directly from GCS without ingestion.

External Table Setup:

Format: AVRO

Source URI:
```bash
gs://<bucket_name>/hive/<destination_prefix>/<schema_table>/ingested_date=*/
```

hivePartitioningOptions set to
```json
"hivePartitioningOptions": {
  "mode": "CUSTOM",
  "sourceUriPrefix": "gs://<bucket>/hive/<destination_prefix>/<schema_table>/{ingested_date:DATE}",
  "requirePartitionFilter": true
}
```

Partition key: ingested_date

Query Pattern:
```sql
SELECT *
FROM dataset.table_ext
WHERE ingested_date = '2025-11-17';
```

BigQuery auto-detects new folders and treats them as partitions.

Diagram
```mermaid
flowchart LR
    PM[Partition Mover] --> HIVE[Hive Bucket - ingested_date=YYYY-MM-DD]
    HIVE --> BQEXT[BigQuery External Table - Hive Partitioned]
```

Best for:
* Raw/Bronze layer
* Near-real-time access
* Simplest maintenance

🟩 Option B — Orchestrated Native BigQuery Partitions (Curated Layer)

Here the external table is used only as a staging layer.

A scheduled or event-triggered orchestration job loads each partition into a native BigQuery table.

Native Table Advantages:
* Faster queries
* Lower long-term cost
* Schema enforcement
* Upsert/merge logic

Orchestration Flow
* Files land in Hive bucket
* External table sees the new partition
* Orchestration step loads partition into native table
* Optional: MERGE for CDC/upsert logic

Diagram
```mermaid
flowchart LR
  HIVE["Hive Bucket<br/>ingested_date=YYYY-MM-DD"] --> BQEXT["External Table"]
  BQEXT --> ORCH["Orchestration Step<br/>(Cloud Run / Composer / Scheduler)"]
  ORCH --> BQNATIVE["Native Partitioned Table"]
```