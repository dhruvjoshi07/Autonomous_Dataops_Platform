import json
import os
import sys
import uuid

from dotenv import load_dotenv
from redis.exceptions import ResponseError
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine.iceberg_session import create_iceberg_spark_session
from engine.memory import DataOpsMemory, LockHeartbeat
from engine.transformations import process_and_validate_record


TABLE = "lakehouse.sales.stream_orders"
GROUP = "phase5-replay"
OUTPUT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("order_id", IntegerType(), False),
        StructField("user_id", IntegerType(), False),
        StructField("amount", DoubleType(), False),
        StructField("currency", StringType(), False),
        StructField("status", StringType(), False),
        StructField("event_ts", StringType(), False),
    ]
)


def _validate_fingerprint(fingerprint):
    if not isinstance(fingerprint, str) or len(fingerprint) != 64 or any(
        char not in "0123456789abcdef" for char in fingerprint
    ):
        raise ValueError("Fingerprint must be a lowercase SHA-256 digest")
    return fingerprint


def _ensure_group(redis_client, stream):
    try:
        redis_client.xgroup_create(stream, GROUP, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _read_events(redis_client, fingerprint, consumer_name, count):
    stream = f"pending_replay:{fingerprint}"
    _ensure_group(redis_client, stream)
    if redis_client.xlen(stream) == 0:
        for source_id, fields in redis_client.xrange(
            "pending_replay",
            min="-",
            max="+",
        ):
            if fields.get("fingerprint") != fingerprint:
                continue
            marker = f"replay-index:{fingerprint}:{source_id}"
            if not redis_client.get(marker):
                redis_client.xadd(
                    stream,
                    {
                        "fingerprint": fingerprint,
                        "original_stream_id": source_id,
                        "event": fields["event"],
                    },
                )
                redis_client.set(marker, "1", ex=30 * 24 * 60 * 60)
    claimed = redis_client.xautoclaim(
        stream,
        GROUP,
        consumer_name,
        min_idle_time=60_000,
        start_id="0-0",
        count=count,
    )
    claimed_messages = claimed[1] if len(claimed) > 1 else []
    if claimed_messages:
        return stream, claimed_messages
    response = redis_client.xreadgroup(
        GROUP,
        consumer_name,
        {stream: ">"},
        count=count,
        block=1000,
    )
    return stream, response[0][1] if response else []


def _transform_events(messages, transformer):
    records = []
    for message_id, fields in messages:
        raw_event = fields.get("event")
        if not isinstance(raw_event, str):
            raise ValueError(f"Replay message {message_id} has no event")
        event = json.loads(raw_event)
        raw_data = event.get("raw_data")
        if not isinstance(raw_data, dict):
            raise ValueError(
                f"Replay message {message_id} has no structured payload"
            )
        result = transformer(json.dumps(raw_data, sort_keys=True))
        if not result.get("is_valid"):
            raise ValueError(
                f"Replay message {message_id} is not valid under the approved patch"
            )
        records.append(result["record"])
    return records


def _merge_records(spark, records):
    if not records:
        return 0
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.sales")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            event_id STRING,
            order_id INT,
            user_id INT,
            amount DOUBLE,
            currency STRING,
            status STRING,
            event_ts STRING
        )
        USING iceberg
        """
    )
    batch = spark.createDataFrame(records, schema=OUTPUT_SCHEMA)
    view_name = f"replay_{uuid.uuid4().hex}"
    batch.createOrReplaceTempView(view_name)
    try:
        spark.sql(
            f"""
            MERGE INTO {TABLE} AS target
            USING {view_name} AS source
            ON target.event_id = source.event_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(view_name)
    return len(records)


def replay_fingerprint(
    redis_client,
    fingerprint,
    spark=None,
    memory=None,
    transformer=None,
    consumer_name=None,
    count=100,
):
    fingerprint = _validate_fingerprint(fingerprint)
    memory = memory or DataOpsMemory(redis_client=redis_client)
    consumer_name = consumer_name or f"replay-{os.getpid()}"
    stream, messages = _read_events(
        redis_client,
        fingerprint,
        consumer_name,
        count,
    )
    if not messages:
        return 0

    ttl_seconds = int(os.getenv("LOCK_TTL_SECONDS", "300"))
    token = uuid.uuid4().hex
    if not memory.acquire_dedup_lock(
        fingerprint,
        ttl_seconds=ttl_seconds,
        token=token,
    ):
        raise RuntimeError("Cannot replay while another worker owns the fingerprint")
    own_spark = spark is None
    try:
        spark = spark or create_iceberg_spark_session(
            "DataOpsIdempotentReplay"
        )
        with LockHeartbeat(
            memory,
            fingerprint,
            token,
            ttl_seconds=ttl_seconds,
        ):
            records = _transform_events(
                messages,
                transformer or process_and_validate_record,
            )
            written = _merge_records(spark, records)
        for message_id, _ in messages:
            redis_client.xack(stream, GROUP, message_id)
        if not memory.release_dedup_lock(fingerprint, token=token):
            raise RuntimeError("Could not release replay lock")
        return written
    except Exception:
        memory.release_dedup_lock(fingerprint, token=token)
        raise
    finally:
        if own_spark and spark is not None:
            spark.stop()


def main():
    import argparse
    from redis import Redis

    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Replay pending DLQ events for one healed fingerprint"
    )
    parser.add_argument("fingerprint")
    args = parser.parse_args()
    redis_client = Redis.from_url(
        os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
        decode_responses=True,
    )
    try:
        replayed = replay_fingerprint(redis_client, args.fingerprint)
        print(f"Replayed or already present records: {replayed}")
    finally:
        redis_client.close()


if __name__ == "__main__":
    main()
