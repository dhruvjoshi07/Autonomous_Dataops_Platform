from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def main():
    spark = (
        SparkSession.builder.appName("IcebergLakehouseFoundation").master("local[2]")
        .config(
            "spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,"
            "org.apache.iceberg:iceberg-aws-bundle:1.5.2,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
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
            "jdbc:postgresql://127.0.0.1:15432/iceberg_catalog",
        )
        .config("spark.sql.catalog.lakehouse.jdbc.user", "admin")
        .config("spark.sql.catalog.lakehouse.jdbc.password", "password")
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            "s3a://lakehouse/warehouse",
        )
        .config(
            "spark.sql.catalog.lakehouse.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://localhost:9000")
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", "admin")
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "password123")
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("WARN")

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.sales")
        spark.sql(
            """
            CREATE TABLE IF NOT EXISTS lakehouse.sales.orders (
                order_id INT,
                user_id INT,
                amount DOUBLE,
                status STRING
            )
            USING iceberg
            """
        )
        spark.sql("DELETE FROM lakehouse.sales.orders")

        schema = StructType(
            [
                StructField("order_id", IntegerType(), False),
                StructField("user_id", IntegerType(), False),
                StructField("amount", DoubleType(), False),
                StructField("status", StringType(), False),
            ]
        )
        data_v1 = [
            (1, 101, 500.0, "PENDING"),
            (2, 102, 1200.0, "PAID"),
        ]
        spark.createDataFrame(data_v1, schema).writeTo(
            "lakehouse.sales.orders"
        ).append()
        first_snapshot_id = (
            spark.sql(
                "SELECT snapshot_id FROM lakehouse.sales.orders.snapshots"
            )
            .orderBy("committed_at", ascending=False)
            .first()["snapshot_id"]
        )

        print("--- Snapshot 1 (Initial Data) ---")
        spark.sql(
            "SELECT * FROM lakehouse.sales.orders ORDER BY order_id"
        ).show()

        spark.sql(
            "UPDATE lakehouse.sales.orders "
            "SET status = 'COMPLETED' WHERE order_id = 1"
        )
        print("--- Snapshot 2 (After ACID Update) ---")
        spark.sql(
            "SELECT * FROM lakehouse.sales.orders ORDER BY order_id"
        ).show()

        snapshots_df = spark.sql(
            "SELECT snapshot_id, committed_at, operation "
            "FROM lakehouse.sales.orders.snapshots"
        )
        print("--- Iceberg Snapshot History ---")
        snapshots_df.orderBy("committed_at").show(truncate=False)

        print(f"--- Time-Travel to First Snapshot ({first_snapshot_id}) ---")
        spark.sql(
            "SELECT * FROM lakehouse.sales.orders "
            f"VERSION AS OF {first_snapshot_id} ORDER BY order_id"
        ).show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
