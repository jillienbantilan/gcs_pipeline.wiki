# 📄 Hive Partition Handling

This page explains how day-wise Hive partitions in GCS are mapped into BigQuery and how the pipeline handles late-arriving data, backfills, and partition refreshes.

## 🔷 1. GCS Hive Folder Structure

The Partition Mover organizes Datastream AVRO files into Hive-style folders:

```bash
gs://hive/<destination_prefix>/<schema_table>/ingested_date=YYYY-MM-DD/<file>.avro
```

This structure allows BigQuery to automatically interpret ingested_date as a partition key.

Example:
```bash
gs://hive/wholesale/dbo_txfooter/ingested_date=2025-11-17/part-000.avro
```
## 🔷 2. Why Hive Partitioning?

Hive-style folder prefixes allow BigQuery to understand partitions even when reading directly from GCS, without ingestion.

Benefits:

* Automatic detection of new partitions
* Efficient queries using partition filters
* Natural handling of late data
* Easy to reprocess individual days
* Simple backfill procedure

## 🔷 3. Approach Options

There are two architectural approaches to choose from depending on our needs.

### 🟦 Option A — Hive-Partitioned External Table

BigQuery reads directly from GCS.
No ingestion → simplest maintenance.

External Table Setup:

Format: AVRO

Source URI:
```bash
gs://hive/<destination_prefix>/<schema_table>/ingested_date=*/
```

Hive partition configuration:
```json
"hivePartitioningOptions": {
  "mode": "CUSTOM",
  "sourceUriPrefix": "gs://hive/<destination_prefix>/<schema_table>/{ingested_date:DATE}",
  "requirePartitionFilter": true
}
```

Query Pattern:
```sql
SELECT *
FROM dataset.table_ext
WHERE ingested_date = '2025-11-17';
```

Diagram:
```mermaid
flowchart LR
    PM[Partition Mover] --> HIVE[Hive Bucket - ingested_date=YYYY-MM-DD]
    HIVE --> BQEXT[BigQuery External Table - Hive Partitioned]
```

Best for:

* Raw/Bronze layer
* Near-real-time access
* Quick validation and auditing
* Minimal setup

### 🟩 Option B — Orchestrated Native BigQuery Partitions (Curated Layer)

External table is used only as staging.

A scheduled or event-triggered orchestration job loads each partition into a native BQ partitioned table.

Advantages:

*  Faster queries
*  Lower cost for frequent reporting
*  Schema enforcement
*  Supports MERGE for CDC/upsert logic

Diagram:
```mermaid
flowchart LR
  HIVE["Hive Bucket<br/>ingested_date=YYYY-MM-DD"] --> BQEXT["External Table"]
  BQEXT --> ORCH["Orchestration Step<br/>(Cloud Run / Composer / Scheduler)"]
  ORCH --> BQNATIVE["Native Partitioned Table"]
```
## 🔷 4. Handling Late-Arriving Data

Late data happens when Datastream writes old transactions or when files arrive out of order.

The pipeline handles this naturally:

* Worker extracts the correct ingested_date from the file timestamp
* Worker writes the file into the correct Hive folder
* External table automatically detects the new partition

If using native tables → re-run load job for that specific date

No special logic is required.
The folder structure makes it easy to handle late files correctly.

## 🔷 5. Handling Backfill

Backfill refers to loading historical data (e.g., 2020–2022 data migrated later).

* Backfill works the same way as late data:
* Worker puts files into the correct ingested_date=<date> folder
* External table instantly sees the partitions

Native table can be refreshed one date at a time

For native tables, refresh pattern:
```sql
MERGE INTO dataset.table_native T
USING dataset.table_ext S
ON T.primary_key = S.primary_key
WHEN NOT MATCHED THEN INSERT (...);
```

This lets us safely reload past days without affecting newer data.

## 🔷 6. Summary

* Partition Mover organizes files using ingested_date=YYYY-MM-DD
* BigQuery external tables read these folders directly
* Option A → simplest (raw layer)
* Option B → optimized / curated (native partitions)
* Late data and backfill are naturally handled because files always go to the correct partition folder
* Individual partitions can be reprocessed without touching the whole dataset