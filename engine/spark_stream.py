import json
import os
import sys
import uuid

from dotenv import load_dotenv
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.append(root_dir)
from engine.transformations import process_and_validate_record


load_dotenv()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
os.environ["AWS_ACCESS_KEY_ID"] = os.getenv("MINIO_ACCESS_KEY", "admin")
os.environ["AWS_SECRET_ACCESS_KEY"] = os.getenv(
    "MINIO_SECRET_KEY",
    "password123",
)

kafka_brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
raw_topic = os.getenv("RAW_TOPIC", "raw_events")
dlq_topic = os.getenv("DLQ_TOPIC", "dlq_events")
pg_port = os.getenv("POSTGRES_PORT", "15432")
pg_host = os.getenv("POSTGRES_HOST", "127.0.0.1")
pg_user = os.getenv("POSTGRES_USER", "admin")
pg_password = os.getenv("POSTGRES_PASSWORD", "password")
minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
minio_access_key = os.getenv("MINIO_ACCESS_KEY", "admin")
minio_secret_key = os.getenv("MINIO_SECRET_KEY", "password123")
checkpoint_location = (
    os.getenv("SPARK_CHECKPOINT_LOCATION")
    or (
        "file:///C:/temp/spark_checkpoints/stream_orders"
        if os.name == "nt"
        else "file:///tmp/spark_checkpoints/stream_orders"
    )
)

spark = (
    SparkSession.builder.appName("AutonomousDataOpsStreaming")
    .master("local[1]")
    .config(
        "spark.driver.extraJavaOptions",
        "-Daws.region=us-east-1",
    )
    .config(
        "spark.executor.extraJavaOptions",
        "-Daws.region=us-east-1",
    )
    .config("spark.hadoop.io.native.lib.available", "false")
    .config("spark.hadoop.hadoop.native.lib", "false")
    .config(
        "spark.sql.streaming.checkpointLocation",
        checkpoint_location,
    )
    .config(
        "spark.hadoop.fs.file.impl",
        "org.apache.hadoop.fs.RawLocalFileSystem",
    )
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,"
        "org.apache.iceberg:iceberg-aws-bundle:1.5.2,"
        "org.postgresql:postgresql:42.7.3",
    )
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config(
        "spark.sql.catalog.lakehouse.catalog-impl",
        "org.apache.iceberg.jdbc.JdbcCatalog",
    )
    .config(
        "spark.sql.catalog.lakehouse.uri",
        f"jdbc:postgresql://{pg_host}:{pg_port}/iceberg_catalog",
    )
    .config("spark.sql.catalog.lakehouse.jdbc.user", pg_user)
    .config("spark.sql.catalog.lakehouse.jdbc.password", pg_password)
    .config(
        "spark.sql.catalog.lakehouse.warehouse",
        "s3a://lakehouse/warehouse",
    )
    .config(
        "spark.sql.catalog.lakehouse.io-impl",
        "org.apache.iceberg.aws.s3.S3FileIO",
    )
    .config("spark.sql.catalog.lakehouse.s3.endpoint", minio_endpoint)
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", minio_access_key)
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", minio_secret_key)
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.region", "us-east-1")
    .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
    .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
    .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
    .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.sales")
spark.sql(
    """
    CREATE TABLE IF NOT EXISTS lakehouse.sales.stream_orders (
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

target_schema = StructType(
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

dlq_producer = KafkaProducer(
    bootstrap_servers=kafka_brokers,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)


def process_micro_batch(batch_df, batch_id: int):
    rows = batch_df.selectExpr("CAST(value AS STRING) as raw_str").collect()
    if not rows:
        return

    valid_records = []
    dlq_count = 0

    for row in rows:
        result = process_and_validate_record(row["raw_str"])
        if result["is_valid"]:
            valid_records.append(result["record"])
        else:
            dlq_producer.send(dlq_topic, value=result["dlq_payload"])
            dlq_count += 1

    if dlq_count > 0:
        dlq_producer.flush()

    if valid_records:
        clean_df = spark.createDataFrame(valid_records, schema=target_schema)
        view_name = f"stream_orders_batch_{uuid.uuid4().hex}"
        clean_df.createOrReplaceTempView(view_name)
        try:
            spark.sql(
                f"""
                MERGE INTO lakehouse.sales.stream_orders AS target
                USING {view_name} AS source
                ON target.event_id = source.event_id
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        finally:
            spark.catalog.dropTempView(view_name)

    print(
        f"[Batch {batch_id}] Processed={len(rows)} | "
        f"Iceberg_Written={len(valid_records)} | DLQ_Routed={dlq_count}"
    )


raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_brokers)
    .option("subscribe", raw_topic)
    .option("startingOffsets", "latest")
    .load()
)

query = (
    raw_stream.writeStream.foreachBatch(process_micro_batch)
    .option(
        "checkpointLocation",
        checkpoint_location,
    )
    .trigger(processingTime="3 seconds")
    .start()
)

print(
    "[Spark Streaming] Listening on 'raw_events'... "
    "Valid -> Iceberg | Errors -> 'dlq_events'"
)
query.awaitTermination()
