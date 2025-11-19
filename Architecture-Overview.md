This document provides a high-level view of the real-time ingestion pipeline used to process Datastream CDC files from GCS into BigQuery using event-driven architecture, Pub/Sub backpressure, and Hive-style partitioned storage.

# 1. Purpose of the System

The ingestion pipeline enables:

* Real-time or near real-time loading of CDC data
* Support for multiple Datastream sources and multiple tables
* Reliable, scalable file processing using event-driven design
* Automatic organization of files into ingested_date Hive partitions
* Query-ready data via BigQuery external table
* Proper handling of late data and backfill

This architecture allows large data volumes to be processed safely without overloading the system.

# 2. High-Level Architecture Diagram
```mermaid
flowchart LR
  DS[Datastream] --> GCS[GCS Landing Bucket]
  GCS -->|OBJECT_FINALIZE| PUB[Pub/Sub Topic finalize-events]
  PUB --> SUB[Subscription]
  SUB --> PM[Partition Mover - Cloud Run / Cloud Function]
  PM --> HIVE[Hive Partitioned Bucket]
  HIVE --> BQ[BigQuery External Table]
```
# 3. Key Components

## Datastream

> Captures inserts, updates, deletes from source DB
> Outputs AVRO files into GCS using a deterministic folder structure
> Handles snapshot + CDC phases

## GCS Landing Bucket

> Stores raw Datastream AVRO files
> Emits OBJECT_FINALIZE events when files are completed

## Pub/Sub

> Event queue that buffers incoming file finalize events
> Provides backpressure, retries, and at-least-once delivery
> Enables competing-consumer scaling

## Partition Mover Worker (Cloud Run or Cloud Functions Gen2)

> Processes events from Pub/Sub
> Ensures idempotent file handling
> Performs file copy → checksum verify → delete
> Organizes files into Hive-style partitions

## Hive Partitioned Bucket

Folder structure:
```php-template
hive/<stream>/<table>/ingested_date=YYYY-MM-DD/<file>
```

Supports big data partitioning, backfill, and late arrivals.

## BigQuery External Table

> Reads AVRO directly from GCS
> Uses Hive partitioning
> Automatically discovers new date partitions
> Acts as your raw/bronze layer

# 4. End-to-End Flow Summary

1. Datastream writes AVRO files to GCS
2. GCS emits OBJECT_FINALIZE when file is ready
3. Pub/Sub receives finalize events and queues them
4. Worker processes each finalize event:

* idempotency check
* copy AVRO file → Hive partition
* verify checksum
* delete source file if safe
* update metadata table

5. BigQuery external table automatically sees new partitions

# 5. Major Design Patterns Used

* Event-driven micro-ingestion (GCS → Pub/Sub → Worker)
* Competing consumers for horizontal scaling
* Backpressure via Pub/Sub
* Idempotency using metadata table
* Safe file movement (copy → verify → delete)
* Hive-style partitioning for BigQuery efficiency
* Late and backfill-aware partitioning