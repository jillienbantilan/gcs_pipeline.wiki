Real-Time Ingestion Pipeline: Datastream → GCS → Pub/Sub → Cloud Run → BigQuery

Welcome to the documentation for the real-time ingestion pipeline.
This Wiki explains the full architecture, ingestion flow, operational scenarios, and component behavior that supports:

* Multiple Datastreams

* Multiple tables

* Real-time CDC ingestion

* Hive-style partitioned storage in GCS

* External tables in BigQuery

* Reliable and idempotent file movement

* Backpressure handling using Pub/Sub

* Late data & backfill scenarios

```mermaid
flowchart LR
  DS[Datastream] --> GCS[GCS Landing Bucket]
  GCS -->|OBJECT_FINALIZE| PUB[Pub/Sub Topic: finalize-events]
  PUB --> SUB[Subscription]
  SUB --> PM[Partition Mover]
  PM --> HIVE[Hive Partitioned Bucket]
  HIVE --> BQ[BigQuery External Table]
```