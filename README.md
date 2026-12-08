# Autonomous DataOps Platform

## Phase 1: Local Iceberg lakehouse

This repository contains a local development stack for Redpanda, PostgreSQL,
Redis, and MinIO, plus a PySpark script that exercises Apache Iceberg writes,
updates, and snapshot time travel.

### Prerequisites

- Docker Desktop installed and running, with the `docker compose` command
  available.
- Python 3.8–3.12 for PySpark 3.5.1. Phase 3 dependencies require Python 3.9
  or newer.
- Java 11 or 17. Spark 3.5.1 does not target Java 25; check with
  `java -version`.

### Setup

From the repository root, create and activate a virtual environment on Windows:

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

Install the Python dependencies:

```powershell
pip install -r requirements.txt
```

Start the local services:

```powershell
docker compose -f infra/docker-compose.yml up -d
```

The PostgreSQL initialization script and MinIO bucket initialization run when
the services start. The PostgreSQL init script only runs when its data
directory is first initialized.

Run the Iceberg test:

```powershell
python engine/test_iceberg_lakehouse.py
```

On its first run, Spark downloads the required Maven packages. Each run clears
the demo table before inserting its sample records, so existing rows in
`lakehouse.sales.orders` are replaced. The script uses the local development
credentials defined in the Compose file.

MinIO's console is at <http://localhost:9001> (`admin` / `password123`). The
bucket is `lakehouse`, and Iceberg data is written beneath
`warehouse/sales/orders/`. These credentials and exposed local services are
for development only; do not use them in a shared or production environment.

Stop the services with:

```powershell
docker compose -f infra/docker-compose.yml down
```

## Phase 2: Streaming validation and chaos testing

Phase 2 creates a data contract, validates Kafka events, writes valid records
to `lakehouse.sales.stream_orders`, and routes invalid records to
`dlq_events`.

Install the additional dependencies:

```powershell
pip install -r requirements.txt
```

Create the Kafka topics and start the streaming engine in separate terminals:

```powershell
docker exec dataops-kafka rpk topic create raw_events dlq_events
python engine/spark_stream.py
```

Start normal traffic in a second terminal:

```powershell
python simulator/producer.py
```

Inject all chaos modes in a third terminal:

```powershell
python simulator/chaos_engine.py all
```

Inspect DLQ records with:

```powershell
docker exec dataops-kafka rpk topic consume dlq_events --num 6
```

On Windows, PySpark 3.5.1 uses Java 17 and Python 3.11. If the Spark process
cannot find `HADOOP_HOME` or `winutils.exe`, set those variables before
starting `engine/spark_stream.py`. The streaming checkpoint directory is
ignored by Git.

For Windows systems where Spark's Hadoop native libraries are incompatible,
run the stream in the matching Spark Docker image. Set
`SPARK_CHECKPOINT_LOCATION` to a mounted directory to keep checkpoints off the
system drive. For example, mount `D:\ADP_Spark\checkpoints` at `/checkpoints`
and set `SPARK_CHECKPOINT_LOCATION=file:///checkpoints/stream_orders`.

## Phase 3: DLQ deduplication and semantic error memory

The DLQ coordinator consumes `dlq_events` and acquires a Redis
`SET NX EX` lock per structural fingerprint for 300 seconds. Duplicate events
are preserved in the `pending_replay` Redis Stream. For the first event, a
known fix is routed to `patch_reuse_requests`; a novel error is routed to
`diagnostic_requests`. The AI/patch-authoring worker and the downstream
validated patch/replay worker are integration boundaries and are not included
in this repository.

The `DataOpsMemory` interface in `engine/memory.py` creates and queries
PostgreSQL `dataops.error_memory` using cosine similarity. A match at or above
`0.92` goes to the `patch_reuse_requests` Redis Stream for downstream
validation/replay; novel errors go to `diagnostic_requests`. Resolved patches
can be stored with `DataOpsMemory.save_resolved_fix(fingerprint, event,
patch_code, pr_url)`. Embeddings use the local
`sentence-transformers/all-MiniLM-L6-v2` model (384 dimensions). Fingerprints
use error category, error type, and sorted raw-data field names, while the
embedding summary excludes error messages and payload values.

The lock token is included in diagnostic and patch-reuse requests. A
downstream worker can release the lock after resolution using
`DataOpsMemory.release_dedup_lock(fingerprint, token)`; a compare-and-delete
script prevents it from releasing a newer owner's lock. Otherwise the lock
expires after 300 seconds.

To keep the large embedding-model dependencies and cache off `C:`, create a
dedicated Phase 3 environment on `D:` and start the coordinator from the
repository root:

```powershell
New-Item -ItemType Directory -Force D:\ADP_Spark | Out-Null
py -3.11 -m venv D:\ADP_Spark\venv_phase3
& D:\ADP_Spark\venv_phase3\Scripts\Activate.ps1
$env:PIP_CACHE_DIR = "D:\ADP_Spark\pip-cache"
$env:HF_HOME = "D:\ADP_Spark\huggingface"
pip install -r requirements.txt
python engine/dlq_coordinator.py
```

Set `CONTROL_DATABASE_URL`, `REDIS_URL`, `KAFKA_BOOTSTRAP_SERVERS`,
`HF_HOME`, `TORCH_HOME`, or `SEMANTIC_SIMILARITY_THRESHOLD` to override the
local defaults. The `pgvector` extension, `error_memory` table, and HNSW
cosine index are verified on the existing PostgreSQL `pgvector/pgvector:pg15`
service and are also created at coordinator startup. The init SQL does not
need to be rerun on an existing data volume.
