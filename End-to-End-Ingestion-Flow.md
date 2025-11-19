This section describes the full ingestion pipeline from Datastream to BigQuery.
Each step is explained with diagrams and operational details.

🔷 **1. Datastream → GCS Landing Bucket**

Datastream captures:

* Inserts
* Updates
* Deletes
* Snapshot + CDC

and writes AVRO files into a structured folder layout.

Folder Format:
```php-template
gs://stream2gcs/<stream>/<table>/<YYYYMMDDHHMM>/file.avro
```

```mermaid
flowchart LR
  DS[Datastream] --> GCS[GCS Landing Bucket<br/>Raw AVRO Files]
```

🔷 2. GCS Finalize Event → Pub/Sub Topic

Every time Datastream finishes writing a file, GCS emits:

```ngix
OBJECT_FINALIZE
```

This event is forwarded to Pub/Sub.

**Why this matters**

* > Prevents polling
* > Event-driven processing
* > Supports real-time ingestion
* > Enables backpressure via Pub/Sub

Diagram
```mermaid
flowchart LR
  GCS[GCS Landing Bucket] -->|OBJECT_FINALIZE| PUB[Pub/Sub Topic<br/>finalize-events]
```

🔷 **3. Pub/Sub Topic → Subscription (Event Queue)**

Pub/Sub acts as the buffer layer:

* Stores all incoming finalize events
* Handles bursts of 100–10,000 events
* Ensures at-least-once delivery
* Uses exponential backoff for retries
* Supports DLQ for repeated failures

Diagram
```mermaid
flowchart LR
  PUB[Pub/Sub Topic] --> SUB[Subscription<br/>finalize-events-sub]
```

🔷 **4. Pub/Sub Subscription → Partition Mover Worker**

The worker (Cloud Run or Cloud Function Gen2):

Performs:

* Idempotency check
* File copy to Hive bucket
* CRC32C checksum verification
* Delete source file only if successful
* Update metadata table
* Competing Consumers Pattern

Multiple workers process messages in parallel.

Diagram
```mermaid
flowchart LR
  SUB[Subscription] --> W1[Worker Instance 1]
  SUB --> W2[Worker Instance 2]
  SUB --> W3[Worker Instance 3]

  W1 --> HIVE[Hive Bucket]
  W2 --> HIVE
  W3 --> HIVE
```

🔷 5. Worker → Hive-Style Partitioned Bucket

Files are written to:

```php-template
gs://hive/<stream>/<table>/ingested_date=YYYY-MM-DD/<file>.avro
```

Supports:

* Late-arriving data
* Backfill
* Automatic partition recognition
* Per-table organization

Diagram
```mermaid
flowchart LR
  W[Partition Mover] --> HIVE[Hive Bucket<br/>ingested_date=YYYY-MM-DD]
```

🔷 **6. Hive Bucket → BigQuery External Table**

BigQuery reads directly from GCS using:

* AVRO format
* Hive partitioning
* Automatic discovery of new partitions

**External Table Behavior**

* No ingestion cost
* Query only the partitions you filter
* Perfect for raw/bronze layer

Diagram
```mermaid
flowchart LR
  HIVE[Hive Partitioned Bucket] --> BQ[BigQuery External Table]
```

🔷 7. Optional: External → Native BigQuery Table

If we decide to build a curated “silver/gold” layer:

* Load partition-by-partition
* Use MERGE to avoid duplicates
* Automatically update downstream models

Diagram
```mermaid
flowchart LR
  BQE[BigQuery External Table] --> BQN[Native Partitioned Table<br/>Optional Curated Layer]
```


🎉 End-to-End Combined Diagram

For summary:

```mermaid
flowchart LR
  DS[Datastream] --> GCS[GCS Landing Bucket]
  GCS -->|OBJECT_FINALIZE| PUB[Pub/Sub Topic]
  PUB --> SUB[Subscription]
  SUB --> PM[Partition Mover]
  PM --> HIVE[Hive Partitioned Bucket]
  HIVE --> BQ[BigQuery External Table]
```

