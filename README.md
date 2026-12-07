# Autonomous DataOps Platform

## Phase 1: Local Iceberg lakehouse

This repository contains a local development stack for Redpanda, PostgreSQL,
Redis, and MinIO, plus a PySpark script that exercises Apache Iceberg writes,
updates, and snapshot time travel.

### Prerequisites

- Docker Desktop installed and running, with the `docker compose` command
  available.
- Python 3.8–3.12 for the pinned PySpark 3.5.1 version.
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
