# Operational Scenarios

The ingestion pipeline should be designed not only for the normal flow but also to handle the operational scenarios that must be addressed in a Datastream → GCS → BigQuery architecture.

###  🟥 Scenario 1 — Too Many Finalise Events at Once
✔ Challenge

Datastream can generate 100–10,000 OBJECT_FINALIZE events in bursts during high CDC activity or snapshots. This can overload workers and cause duplicate processing.

To safely handle large bursts of finalize events, the pipeline applies a combination of throttling, backpressure, safe retries, and idempotency.

### 1. Pub/Sub Backpressure (Queue All Events)

Instead of processing finalize events directly from GCS:

* All events are pushed into a Pub/Sub topic
* Pub/Sub stores unlimited events temporarily
* Workers pull messages only when they have capacity

This absorbs spikes and prevents overload.

### 2. Worker Throttling (Control Parallel Processing)

Workers are configured with controlled scaling:

* max_instances → caps worker count
* concurrency → limits messages processed per worker

This ensures:

* Predictable pipeline throughput
* No uncontrolled auto-scaling
* No GCS or BigQuery quota bursts
* No API throttling during event storms

### 3. Idempotency via Metadata Table (Safe Reprocessing)

Pub/Sub can deliver the same event more than once.
To avoid duplicates, the worker enforces idempotent processing:

Generate a unique file_key = bucket/object#generation

Check metadata table:

* > If status = SUCCESS → skip
* > Else → process normally
* > After successful copy+verify+delete, mark status = SUCCESS

Result:
Retries never cause duplicate data, duplicate deletes, or duplicate partition inserts.

### 4. Exponential Backoff for Transient Errors

If a worker hits a temporary failure:

* Network issue
* GCS rate limit
* Timeout
* CRC mismatch

The worker returns an error (no ack).
Pub/Sub automatically retries the message using exponential backoff, meaning:

* First retries are fast
* Later retries slow down

This protects:

* GCS
* Workers
* BigQuery
* Overall pipeline stability

### 5. DLQ for Persistent Failures

After a configurable number of attempts (e.g., 10), Pub/Sub moves the message to a Dead Letter Queue (DLQ).

This ensures:

* No infinite retry loops
* Main pipeline keeps running
* Failed files can be manually reviewed
* No event is lost

📘 Diagram
```mermaid
flowchart TB
    A["GCS OBJECT_FINALIZE events (burst)"] --> B["Pub/Sub Topic (buffer/backpressure)"]
    B --> C["Subscription (event queue)"]

    C --> D["Workers (Cloud Run / CF Gen2)"]
    D --> E["Throttling limits: max_instances, concurrency"]

    D --> F["Build file_key and check metadata"]
    F --> G{"Status == SUCCESS?"}
    G -- Yes --> H["Skip (idempotent)"]
    G -- No --> I["Process file"]

    I --> J{"Processing error?"}
    J -- No --> K["Ack message (done)"]

    J -- Yes --> L["Return error (retry)"]
    L --> M["Exponential Backoff"]
    M --> D

    M --> N["After max attempts"]
    N --> O["DLQ Topic"]

```
###  🟦 Scenario 2 — Reliable File Movement (Copy → Verify → Delete)
✔ Challenge

Files coming from Datastream are first written to the landing bucket.
We must ensure each file is safely transferred to the final Hive partition folder without:

* corruption
* duplication
* missing files
* incomplete transfers
* overwriting newer data

This requires careful handling under retries, failures, and duplicates.

### 🔷 How the Pipeline Handles It

The pipeline uses a safe, atomic, idempotent movement process to guarantee file integrity end-to-end.

### 1. Atomic Transfer: Copy → Verify → Delete

To ensure files are fully and correctly transferred, the worker uses this sequence:

Step A: Copy

* Copy file from landing bucket → hive partition bucket
* Copy must be completed fully before moving forward

Step B: Verify (Checksum)

* Compute CRC32C checksum for source and destination
* Only proceed if checksums match
* This ensures the copied file is identical to the original

Step C: Delete (Generation-Match Delete)

* Delete the source file using its generation number
* If Datastream rewrote the file (newer generation), deletion is blocked
* This prevents accidental deletion of updated files

Result:
You never lose data due to partial copies, corruption, or overwrites.

### 2. Reliable Retries (Idempotent Behavior)

If any step fails:

* Worker returns error
* Pub/Sub retries the message
* Worker checks metadata table before reprocessing

Why this is safe:

* > If a file was already processed → metadata = SUCCESS → skip
* > If the previous attempt failed → worker retries the same steps cleanly

This prevents:

* duplicate copies
* double deletion
* corrupt files
* missing partitions

Retries can happen multiple times without causing data issues.
```markdown
| Field            | Description                         |
| ---------------- | ----------------------------------- |
| file_key         | `bucket/object#generation` (unique) |
| source_path      | Original Datastream location        |
| destination_path | Hive folder path                    |
| status           | STARTED / FAILED / SUCCESS          |
| attempts         | Number of retries                   |
| error_message    | If any failure occurred             |
| updated_at       | Timestamp                           |
```
This metadata ensures:

* full auditability
* idempotent processing
* predictable retries
* safe skipping of already-processed files

### 4. Alerting and Manual Repair Job (DLQ Handling)

If a file repeatedly fails even after retries:

* Pub/Sub routes it to a DLQ topic
* The main pipeline continues normally
* A manual or automated repair job can inspect and reprocess the failed file

This protects the ingestion flow from being blocked.

Diagram
```mermaid
flowchart TB
    A["Pub/Sub File Event"] --> B["Worker Starts"]
    B --> C["Build file_key and check metadata"]
    C --> D{"Status == SUCCESS?"}
    D -- Yes --> SKIP["Skip (Idempotent)"]
    D -- No --> START["Mark STARTED, attempts + 1"]

    START --> COPY["Copy file to Hive folder"]
    COPY --> CRC["Compare CRC32C checksums"]

    CRC -- Mismatch --> ERR1["Checksum failed"]
    CRC -- Match --> DELETE["Delete source (generation-match)"]

    ERR1 --> META1["Record FAILED"]
    META1 --> RETRY1["Retry (Pub/Sub)"]

    DELETE -- Delete Failed --> ERR2["Delete failed"]
    DELETE -- Delete OK --> SUCCESS["Mark SUCCESS"]

    ERR2 --> META2["Record FAILED"]
    META2 --> RETRY2["Retry (Pub/Sub)"]

    RETRY1 --> DLQ["DLQ after max attempts"]
    RETRY2 --> DLQ

    SUCCESS --> DONE["Finished"]

```
# 🟩 Scenario 3 — Hive Partition Handling in BigQuery
✔ Challenge

Files must be organized under Hive-style folders:
```json
ingested_date=YYYY-MM-DD
```

Folder name can still be configured.

BigQuery must correctly:

* detect new day-based partitions
* support day-wise queries efficiently
* accept late-arriving CDC data
* handle historical backfills
* read external tables directly from GCS
* (TBD) load partitioned native tables

## 🔷 How the Pipeline Handles It
## ✔ 1. Worker writes files into Hive-style day folders

Files are placed into predictable partition folders:
```init
gs://hive/<prefix>/<schema_table>/ingested_date=YYYY-MM-DD/<file>.avro
```

This structure is used by BigQuery to infer partitions automatically.

## ✔ 2. BigQuery External Table auto-discovers partitions

BigQuery uses hivePartitioningOptions:
```json
"hivePartitioningOptions": {
  "mode": "CUSTOM",
  "sourceUriPrefix": "gs://hive/<prefix>/<schema_table>/{ingested_date:DATE}"
}
```

What this enables:

* Partitions auto-appear in BigQuery when new folders land
* No need to refresh metadata
* Zero ingestion cost

## ✔ 3. Late-arriving and backfill data map correctly

Partitioning is based on folder names, not timestamps inside data.

This guarantees:

* Late-arriving files are written to the correct historical partition
* Backfills create or update the intended date folder
* External table immediately reflects new partitions
* No manual reconciliation needed

This behavior is essential for CDC systems where out-of-order data is common.

## ✔ 4. Native BigQuery Table Ingestion (Option B.1 vs B.2)

After external partitions are visible, we may create native tables for:

* Finance analytics
* Reporting dashboards
* Aggregation layers
* MERGE/UPSERT-based CDC correction
* Performance optimization


## 🟦 Option B.1 — Partitioned Load Jobs (Simple Curated Ingestion)

* Load each ingested_date folder into the corresponding native partition
* Suitable for predictable daily ingestion
* Good for datasets without complex CDC (mostly inserts)
* Lower operational complexity
* No orchestration required

Example:
```bash
bq load --source_format=AVRO \
  dataset.native_table$20250101 \
  gs://hive/.../ingested_date=2025-01-01/*.avro
```
## 🟩 Option B.2 — Orchestration Step (Cloud Run / Composer / Scheduler)

The orchestration job:

* Detects which ingested_date partitions have changed
* Loads (or MERGEs) only the affected partitions
* Applies CDC rules (insert/update/delete)
* Enforces schema correctness
* Supports monitoring, retries, and DQ
* Handles backfills and historical corrections

Diagram
```mermaid
flowchart TB

    %% RAW / BRONZE LAYER
    subgraph RAW["Raw Layer – Hive + External Table"]
        PM["Partition Mover<br>(writes ingested_date=YYYY-MM-DD folders)"]
        HIVE["Hive Bucket<br/>gs://hive/<prefix>/<table>/ingested_date=..."]
        EXT["BigQuery External Table<br/>(Hive Partitioned)"]
    end

    PM --> HIVE --> EXT

    %% CURATED OPTIONS
    subgraph CURATED["Native BigQuery Partitions"]
        
        direction TB

        %% Option B.1
        LOAD["Option B.1:<br/>Partitioned Load Jobs"]
        
        %% Option B.2
        ORCH["Option B.2:<br/>Orchestration<br/>(Cloud Run / Composer / Scheduler)"]
        MERGE["MERGE / UPSERT CDC<br/>Apply Inserts, Updates, Deletes"]

        NATIVE["Native Partitioned Table<br/>"]

    end

    EXT --> LOAD --> NATIVE

    EXT --> ORCH --> MERGE --> NATIVE
```
