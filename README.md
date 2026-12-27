# Asynchronous Climate Data Extraction Pipeline

**Backend Engineering Case Study · RIMES for NCMRWF (National Centre for Medium Range Weather Forecasting)** | Async job-processing pipeline enabling researchers to slice and download custom subsets from 100TB+ of NetCDF climate datasets.

* **Scale & Usage:** **7,214** registered users · **50TB+** delivered across top datasets (IMDAA hourly single levels: ~27.3 TB / 529 users; 3-hourly pressure levels: ~23.5 TB / 207 users)
* **Live Throughput Snapshot:** **30** concurrent running jobs · **168** queued · **14 min** avg processing time · **21 min** avg queue wait time
* **Live Portal:** [rds.ncmrwf.gov.in/dashboard](https://rds.ncmrwf.gov.in/dashboard)

> **Note:** Since this was built for NCMRWF, I can't share the production code or internal configs. Instead, this README walks through how i designed the system, the trade offs i made, and what I'd improve next

---

## The Problem & Constraints

Researchers needed custom subsets (filtered by date, time, UTC, coordinates, and weather variables) from **100TB+ of NetCDF climate archives**. Previously, extraction relied on a **manual process** that didn't scale to growing user demand.

A naive synchronous HTTP approach fails here immediately:
* Slicing jobs average **14 minutes** is far beyond standard HTTP request timeouts.
* Output files routinely reach **multi-GB sizes**, blocking web server threads on slow client downloads.
* Heavy overlapping requests or duplicate clicks can easily exhaust disk space, memory, and CPU.

**My Ownership:** I audited the manual extraction workflow and historical request logs (request shapes, file sizes, peak usage windows), translated those findings into a technical design, and built the end-to-end asynchronous job-processing backend.

---

## Architecture

```mermaid
flowchart LR
    Client[Web Client / Dashboard] -->|HTTPS + Auth| API[FastAPI Server]
    API -->|1. Check/Set Idempotency| Redis[(Redis\nIdempotency + Live Progress)]
    API -->|2. Read Dataset Schema JSONB\n& Insert Job Record| PG[(PostgreSQL\nUsers + Datasets + Jobs)]
    API -->|3. Publish Task| RMQ[[RabbitMQ\nFast Queue / Heavy Queue\n+ DLQ]]
    
    RMQ -->|Manual ACK / Prefetch=1| W1[Python Worker Pool\nxarray + NetCDF]
    W1 -->|Read-only Mount| Store[(100TB+ NetCDF\nStorage Array)]
    W1 -->|Write Output File| OutDir[(Output Folder / NFS\n5-day TTL)]
    W1 -->|Update % Progress| Redis
    W1 -->|Persist State Transition| PG
    
    Client -->|Poll / SSE Progress| API
    Client -->|Signed/Auth Download| Nginx[Nginx X-Accel-Redirect]
    Nginx --> OutDir
    Cron[Cleanup Cron Job] -->|Delete >5d Files & Mark EXPIRED| OutDir
    Cron --> PG
```

### Core Stack
* **API & Validation:** FastAPI, PostgreSQL (`JSONB` + GIN index)
* **Queueing & Caching:** RabbitMQ (tiered queues + DLQ), Redis
* **Data Processing:** Python workers using `xarray` / NetCDF
* **Delivery & Lifecycle:** Nginx (`X-Accel-Redirect`), scheduled cron cleanup (5-day TTL)

---

## Key Engineering Decisions

### 1. Two-Layer Idempotency (Redis + PostgreSQL)
* **Decision:** Canonicalize each request payload, compute a `SHA-256` hash, check Redis (`SET key value NX EX`) as a fast path, and enforce durability with a PostgreSQL `UNIQUE (user_id, idempotency_key)` constraint.
* **Why:** Duplicate clicks or retries on 14-minute jobs waste expensive compute and disk space. Returning `200 OK` with the existing `task_id` on an exact match (and `409 Conflict` if a key is reused with a different payload) prevents silent data mismatches.
* **Trade-off:** Adds a bit of extra logic to the submission endpoint and we have to sort / normalize request JSON before hashing so the key order does not break the deduplication. But its well worth it to prevent duplicate 14 minute jobs when user click submit button twice.

### 2. Tiered Queues + Manual ACK (`prefetch_count=1`)
* **Decision:** Estimate request size at submission to route tasks to `fast` vs. `heavy` RabbitMQ queues with a Dead-Letter Queue (DLQ), and configure workers with `prefetch_count=1` and manual `basic_ack()`.
* **Why:** Prevents multi-GB requests from starving smaller slices (head-of-line blocking) and ensures jobs aren't silently lost if a worker crashes or hits OOM mid slice.
* **Trade-off:** Adds a bit of extra routing logic—we have to estimate job size upfront to pick the right queue and cap retries so a bad request can't crash workers in an infinite loop—instead of just using one simple FIFO queue.

### 3. PostgreSQL `JSONB` Over a Separate NoSQL Store
* **Decision:** Store flexible dataset schemas (variables, pressure levels, bounding boxes, time bounds) and validated job parameters in PostgreSQL `JSONB` indexed with GIN, alongside relational `users` and `jobs` tables.
* **Why:** Lets us handle different NetCDF dataset structures (varying variables, pressure levels, and time ranges) without spinning up and maintaining a separate NoSQL database like MongoDB—while keeping foreign keys and ACID guarantees in one place.
* **Trade-off:** Because JSONB is flexible, our FastAPI code has to be stricter about validating JSON shapes before writing them. That's a much simpler trade-off than keeping two separate databases in sync.

### 4. Hot/Cold State Separation & Nginx `X-Accel-Redirect`
* **Decision:** Temporary % progress updates go to Redis, while permanent status changes (`QUEUED`, `RUNNING`, `COMPLETED`, `FAILED`, `EXPIRED`) go to PostgreSQL. For downloads, FastAPI only checks permissions and expiry, then hands the actual file streaming off to Nginx via `X-Accel-Redirect`.
* **Why:** Avoids hammering PostgreSQL with constant progress-bar updates, and stops slow multi-GB downloads from blocking our Python API workers.
* **Trade-off:** Ties our download logic to Nginx's internal folder paths, making a future move to S3 slightly more work—but it's a great trade-off for keeping API performance predictable on a single-host or small-cluster setup.

---

## Real-World Bottlenecks & What I'd Improve Next

* **Queue Wait Time (21 min wait vs. 14 min run):** With 30 workers active and 168 jobs waiting during peak hours, worker capacity is the main bottleneck. Next step: Auto-scale workers when queue depth spikes, and add tighter per-user limits (`429 Too Many Requests`) so one user can't monopolize the queue.
* **Disk Space & File Cleanup:** Cleaning up >5-day files with a cron job on a shared folder works, but a sudden burst of multi-GB requests can still fill up the disk. *Next step:* Check available disk space before queueing heavy jobs, and eventually move output files to S3-style object storage with automatic 5-day expiration and pre-signed URLs
* **Observability & Failure Triage:** Overall averages tell us when the queue is backed up, but debugging specific slowdowns or crashes takes extra digging. *Next step:* Track per-dataset runtimes (p50/p95), DLQ rates, and out-of-memory worker kills in Prometheus/Grafana, with alerts when queue wait times pass a target threshold.

---