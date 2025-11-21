# 📄 Too Many Finalise Events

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

* Pub/Sub queueing (backpressure)
* Worker throttling (limit parallel processing)
* Idempotency (safe even if events repeat)

###  🟦 2.1 Pub/Sub Backpressure (Queueing Layer)

Instead of processing finalize events directly:

* GCS sends OBJECT_FINALIZE
* Event is pushed into a Pub/Sub topic
* Pub/Sub stores messages until workers are ready
* Pub/Sub acts as a buffer, preventing overload.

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

We configure limits so processing happens in a safe way.

Typical controls:

max_instances → limit how many workers can run in parallel

concurrency → limit how many events each worker processes at the same time

This ensures:

* We don’t overwhelm GCS
* We don’t exceed cloud quotas
* Costs stay predictable
* Files are processed steadily

Even if Pub/Sub has 5000 waiting messages, workers process only at a controlled speed.


### 🟦 2.3 Idempotency (Safe if events repeat)

Sometimes Pub/Sub may send the same event more than once because of retries.
This is normal behavior.

To avoid duplicate processing, we use a metadata table.

Process:

Worker receives a finalize message

Worker builds a unique file key:

```init
file_key = bucket/object#generation
```

Worker checks metadata table:

* If file_key is already SUCCESS → skip
* If not → process file normally

Worker updates metadata status after processing.

This guarantees:

* no duplicate copies
* no double deletion
* no repeated partition inserts

Even during retries or duplicates.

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

* Worker does not acknowledged the message
* Pub/Sub retries automatically
* Worker checks metadata again

* > If SUCCESS → skip
* > If not → reprocess

This makes retries safe, because idempotency prevents duplicate processing.

## 🔷 4. What happens if retries keep failing? (DLQ)

Pub/Sub retries messages automatically when a worker fails.
However, sometimes a message still fails after many attempts.

Examples of long-term failures:

* corrupted AVRO file
* missing source file
* wrong folder structure
* permission issue (IAM)
* code bug that affects a specific file

To prevent infinite retries, Pub/Sub moves the message to a Dead Letter Queue (DLQ).

✅ DLQ Behavior

* Pub/Sub retries a message up to a configured limit (example: 10 attempts).
* If it still fails → Pub/Sub sends it to the DLQ topic.
* The main pipeline continues processing other files normally.
* The DLQ message is saved for investigation and safe reprocessing later.

Why DLQ is important

* No finalize event is lost
* Failed files don’t block the pipeline
* We can investigate and repair only the problematic files
* Prevents infinite retry loops that waste cost

Diagram
```mermaid
flowchart LR
  PUB[Pub/Sub Topic] --> SUB[Subscription]
  SUB --> W[Worker]
  W -->|Fail| RETRY[Retry with backoff]
  RETRY -->|Max attempts reached| DLQ[DLQ Topic]
  DLQ --> OPS[Manual/Repair Reprocess]
```