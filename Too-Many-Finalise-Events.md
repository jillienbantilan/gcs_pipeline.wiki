# 📄 Too Many Finalize Events

This page explains how the ingestion pipeline handles large bursts of GCS OBJECT_FINALIZE events, especially when Datastream produces many files at once during CDC spikes or snapshot phases.

## 🔷 1. Problem Description

Datastream can generate hundreds or thousands of AVRO files in a short period.
Each file produces a GCS OBJECT_FINALIZE event, which triggers processing.

Without proper architectural controls, too many finalize events at once can cause:

* Worker overload
* API throttling
* Memory exhaustion
* File processing delays
* Duplicate processing
* System instability

## 🔷 2. Architectural Solution

The system will use three core strategies to safely handle large bursts:

*  Pub/Sub queueing (backpressure)
*  Worker throttling (limit parallel processing)
*  Idempotency (safe even if events repeat)

### 🟦 2.1 Pub/Sub Backpressure (Queueing Layer)

Instead of processing finalize events directly:

* GCS sends OBJECT_FINALIZE
* Event is pushed into a Pub/Sub topic
* Pub/Sub stores messages until workers are ready
* Pub/Sub acts as a buffer, preventing overload

Diagram: Pub/Sub as a Buffer
```mermaid
flowchart LR
  GCS[GCS Finalize Events] --> PUB[Pub/Sub Topic]
  PUB --> SUB[Subscription]
  SUB --> W1[Worker 1]
  SUB --> W2[Worker 2]
  SUB --> W3[Worker 3]
```
### 🟦 2.2 Worker Throttling (Controlled Scaling)

Workers are Cloud Run (or Cloud Functions Gen2).

To avoid overload, we set:

> max_instances → limits how many workers can run in parallel
> concurrency → limits how many messages each worker processes

This ensures:

* We don’t overwhelm GCS
* We don’t exceed cloud quotas
* Costs stay predictable
* Files are processed steadily

Even if Pub/Sub has 5000 messages waiting, workers only process at a safe, controlled rate.

### 🟦 2.3 Idempotency (Safe if events repeat)

Sometimes Pub/Sub may send the same event more than once because of retries.
To avoid duplicate processing, we use a metadata table.

Process:

Worker receives a finalize message
Worker builds a unique file key:
```init
file_key = bucket/object#generation
```

Worker checks metadata table:

> If SUCCESS → skip
> If not → process file

Worker updates metadata status after processing

This prevents:

* duplicate copies
* double deletion
* repeated partition inserts

Diagram:
```mermaid
flowchart TD
    A[Worker receives event] --> B[Create file_key]
    B --> C{file_key exists<br/>as SUCCESS?}
    C -->|Yes| D[Skip - already processed]
    C -->|No| E[Process file]
    E --> F[Update metadata status to SUCCESS]
```
## 🔷 3. What happens when a worker fails?

Failures may happen due to:

* network hiccup
* temporary GCS errors
* timeouts
* checksum mismatch

When a worker fails:

* Worker does not acknowledge the Pub/Sub message
* Pub/Sub retries automatically
* Worker checks metadata again

> If SUCCESS → skip
> If not → reprocess

Retries are safe because idempotency prevents duplicate processing.

## 🔷 4. What happens if retries keep failing? (DLQ)

If a file still fails after several retries, Pub/Sub moves the message to a Dead Letter Queue (DLQ).

Examples of long-term failures:

* corrupted AVRO file
* missing source file
* wrong folder structure
* IAM permission issues
* specific code bug affecting that file

DLQ Behavior

* Pub/Sub retries message up to a limit (e.g., 10 attempts)
* If still failing → moved to DLQ topic
* Main pipeline continues working normally
* DLQ message is saved for investigation and repair

Why DLQ is important

* No finalize event is lost
* Failed files don’t block the pipeline
* Only problematic files need manual review
* Prevents infinite retry loops that waste cost

Diagram:
```mermaid
flowchart LR
  PUB[Pub/Sub Topic] --> SUB[Subscription]
  SUB --> W[Worker]
  W -->|Fail| RETRY[Retry with backoff]
  RETRY -->|Max attempts reached| DLQ[DLQ Topic]
  DLQ --> OPS[Manual/Repair Reprocess]
```
## 🔷 5. Summary

* Datastream can produce many finalize events at once
* Pub/Sub acts as a buffer to handle large bursts safely
* Worker throttling controls concurrency and prevents overload
* Idempotency ensures we only process each file once
* Worker failures trigger automatic retries by Pub/Sub
* Persistent failures are moved to a DLQ for safe investigation
* The overall pipeline remains stable, reliable, and scalable even under heavy load