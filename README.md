# Autonomous Self-Healing DataOps Platform 

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![PySpark](https://img.shields.io/badge/Apache%20Spark-3.5.1-orange?logo=apachespark)
![Iceberg](https://img.shields.io/badge/Apache%20Iceberg-Lakehouse-informational)
![LangGraph](https://img.shields.io/badge/LangGraph-Multi--Agent%20Swarm-purple)
![Gemini](https://img.shields.io/badge/Google%20Gemini-AI%20Patching-4285F4?logo=google)
![Docker](https://img.shields.io/badge/Docker-Zero--Trust%20Sandbox-2496ED?logo=docker)

An event-driven, autonomous DataOps platform that detects real-time streaming schema drift and payload anomalies, deduplicates incidents via Redis distributed locking, retrieves historical fixes using `pgvector` semantic similarity, synthesizes AST-verified code patches via a multi-agent LangGraph + Gemini swarm, validates patches inside an isolated Docker sandbox, opens automated GitOps Pull Requests, and streams live observability to a real-time Command Center.

---

## Live Autonomous Healing Proof

* **Live Automated Pull Request:** [PR #1 — `fix/auto-heal-7d8f275b`](https://github.com/dhruvjoshi07/Autonomous_Dataops_Platform/pull/1) *(Generated autonomously by the LangGraph + Gemini swarm, verified in the isolated Docker sandbox, and opened via GitOps REST API)*
* **Test Suite:** `38/38` unit and end-to-end integration tests passing.

---

## System Architecture

```mermaid
flowchart LR
    A["Redpanda / Kafka"] --> B["PySpark Gatekeeper"]
    B -->|Valid| C[("Apache Iceberg")]
    B -->|Invalid / Drift| D["Redis DLQ & Lock"]
    D --> E{"pgvector >= 0.92?"}
    E -->|Match| F["AST & PII Auditor"]
    E -->|Novel| G["LangGraph Gemini Swarm"]
    G --> F
    F -->|"Confidence >= 0.80"| H["Zero-Trust Docker Sandbox"]
    H -->|Pass| I["GitOps Auto-PR & Replay"]
    H -->|Fail| J["Human Review Queue"]
    I --> K["Live Command Center"]
```

## Phase 1: Local Iceberg Lakehouse

The local development stack runs Redpanda, PostgreSQL with pgvector, Redis,
and MinIO. The PySpark smoke test exercises Apache Iceberg writes, updates,
and snapshot time travel.

### Prerequisites

- Docker Desktop installed and running (`docker compose` available).
- Python 3.9–3.12 for PySpark 3.5.1 and Phase 3+ dependencies.
- Java 11 or 17. Spark 3.5.1 does not target Java 25; verify with
  `java -version`.

### Setup and verification

```powershell
# Create and activate virtual environment
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Start infrastructure services
docker compose -f infra/docker-compose.yml up -d

# Run Iceberg lakehouse smoke test
python engine/test_iceberg_lakehouse.py
```

MinIO Console: <http://localhost:9001> (`admin` / `password123`, bucket:
`lakehouse`).

Stop services:

```powershell
docker compose -f infra/docker-compose.yml down
```

## Phase 2: Streaming Validation and Chaos Testing

Validates Kafka events against `contracts/order_event_v1.json`, commits valid
records to `lakehouse.sales.stream_orders`, and routes schema-drift or
corrupted records to `dlq_events`.

```powershell
# 1. Create Kafka topics and start streaming gatekeeper
docker exec dataops-kafka rpk topic create raw_events dlq_events
python engine/spark_stream.py

# 2. Start normal traffic (Terminal 2)
python simulator/producer.py

# 3. Inject chaos modes (Terminal 3)
python simulator/chaos_engine.py all

# 4. Inspect DLQ events
docker exec dataops-kafka rpk topic consume dlq_events --num 6
```

On Windows, configure `HADOOP_HOME` and `winutils.exe` if required. Set
`SPARK_CHECKPOINT_LOCATION=file:///checkpoints/stream_orders` and mount
`D:\ADP_Spark\checkpoints` at `/checkpoints` to keep checkpoints off `C:`.

## Phase 3: DLQ Deduplication and Semantic Error Memory

Consumes `dlq_events`, acquires a 300-second Redis `SET NX EX` lock per
structural fingerprint, preserves duplicates in `pending_replay`, and queries
PostgreSQL `dataops.error_memory` using all-MiniLM-L6-v2 embeddings
(384-dimensional cosine similarity). Matches at or above `0.92` route to
`patch_reuse_requests`; novel errors route to `diagnostic_requests`.

```powershell
New-Item -ItemType Directory -Force D:\ADP_Spark | Out-Null
py -3.11 -m venv D:\ADP_Spark\venv_phase3
& D:\ADP_Spark\venv_phase3\Scripts\Activate.ps1
$env:PIP_CACHE_DIR = "D:\ADP_Spark\pip-cache"
$env:HF_HOME = "D:\ADP_Spark\huggingface"
pip install -r requirements.txt
python engine/dlq_coordinator.py
```

## Phase 4: Safe Patch Authoring Swarm

Consumes `diagnostic_requests` and `patch_reuse_requests`. Novel errors invoke
Gemini (`gemini-3.5-flash-lite` by default) for constrained function synthesis
and confidence scoring. The deterministic AST and PII auditor enforces exact
function signatures, import/call allowlists, and masked-only payloads, and
rejects broad exception handlers. Only patches with confidence at least `0.80`
are routed to `sandbox_verification_requests`.

```powershell
& D:\ADP_Spark\venv_phase3\Scripts\Activate.ps1
$env:GOOGLE_API_KEY = "<set locally in .env; do not commit>"
python -m agent.worker

# Run Phase 4 tests
python -m unittest discover -s tests -p test_phase4_swarm.py -v
```

## Phase 5: Isolated Verification, GitOps, Replay, and Rollback

Runs generated patches inside a hardened, ephemeral Docker container with a
30-second timeout, 512 MiB RAM, one CPU, and 64 PIDs. The container has
`--network none`, a read-only root filesystem, dropped capabilities, and an
unprivileged user. It checks 50 deterministic golden records and data-quality
assertions before the GitOps integration opens a GitHub Pull Request.

```powershell
# Build the sandbox image
docker build -t adp-sandbox:local sandbox
$env:SANDBOX_IMAGE = (docker image inspect adp-sandbox:local --format '{{.Id}}')

# Start the Phase 5 sandbox and GitOps worker
& D:\ADP_Spark\venv_phase3\Scripts\Activate.ps1
python -m worker.sandbox_worker
```

### Idempotent Replay and Iceberg Time-Travel Rollback

After the reviewed patch has been merged, replay only its fingerprint. Replay
uses Iceberg `MERGE INTO` to avoid duplicate records.

```powershell
# Replay targeted fingerprint after PR merge (uses Iceberg MERGE INTO)
python -m worker.replay_worker <full-sha256-fingerprint>

# Inspect snapshot history or roll back safely
python -m engine.rollback_api history --table lakehouse.sales.stream_orders
python -m engine.rollback_api rollback --table lakehouse.sales.stream_orders --snapshot-id <snapshot-id>

# Run the full test suite
python -m unittest discover -s tests -v
```

## Phase 6: Real-Time Command Center

Serves a live dashboard and JSON/SSE endpoints (`/api/health`,
`/api/overview`, `/api/events`, and `/api/events/stream`) tracking Redis
stream depths, consumer-group pending counts, pgvector resolved fixes, and
agent telemetry.

```powershell
& D:\ADP_Spark\venv_phase3\Scripts\Activate.ps1
python -m command_center.server
```

Open <http://127.0.0.1:8765> in your browser.

## Phase 7B: GitHub Merge Webhook & Automatic Replay

The Command Center accepts signed GitHub `pull_request` webhooks at
`POST /webhooks/github`. When a `fix/auto-heal-<fingerprint-prefix>` pull
request is merged, it queues an `auto_replay_requests` message. The listener
resolves the prefix against saved fixes and pending replay keys, then invokes
the existing idempotent Iceberg `MERGE INTO` replay worker. Replay completion
or failure is visible in Command Center telemetry.

Set a private `GITHUB_WEBHOOK_SECRET` value in the local, git-ignored `.env`
and run the listener alongside the Command Center:

```powershell
& D:\ADP_Spark\venv_phase3\Scripts\Activate.ps1
python -m worker.auto_replay_listener
```

Configure the GitHub webhook to send `pull_request` events to
`https://<your-secure-tunnel>/webhooks/github` with that same secret. Keep the
local Command Center bound to `127.0.0.1`; expose it only through a secured
tunnel when receiving real GitHub deliveries.

## Live Autonomous Healing Proof
[autonomous-dataops-command-center-demo.webm](https://github.com/user-attachments/assets/60555d8a-59cb-4970-b523-f97529d2a797)

Thank You!



