from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    sum,
    count,
    desc,
    window,
    to_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)

# ==========================================================
# Spark Session
# ==========================================================

spark = (
    SparkSession.builder
    .appName("RealTimeOrderAnalytics")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,"
        "org.postgresql:postgresql:42.7.7"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ==========================================================
# Read Stream From Kafka
# ==========================================================

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

# ==========================================================
# Convert Binary to String
# ==========================================================

orders = kafka_df.selectExpr("CAST(value AS STRING) AS json_data")

# ==========================================================
# JSON Schema
# ==========================================================

schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("user_id", StringType(), True),
    StructField("product", StringType(), True),
    StructField("category", StringType(), True),
    StructField("city", StringType(), True),
    StructField("amount", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("payment", StringType(), True),
    StructField("timestamp", StringType(), True)
])

# ==========================================================
# Parse JSON
# ==========================================================

json_df = (
    orders
    .select(from_json(col("json_data"), schema).alias("data"))
    .select("data.*")
    .withColumn(
        "event_time",
        to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss")
    )
    .withWatermark("event_time", "2 minutes")
)

# ==========================================================
# Analytics 1 : Revenue By City
# ==========================================================

city_revenue = (
    json_df
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("city")
    )
    .agg(
        sum("amount").alias("total_revenue"),
        count("*").alias("order_count")
    )
)

# ==========================================================
# Analytics 2 : Orders Per Minute
# ==========================================================

orders_per_minute = (
    json_df
    .groupBy(
        window(col("event_time"), "1 minute")
    )
    .count()
)

# ==========================================================
# Analytics 3 : Failed Orders
# ==========================================================

failed_orders = (
    json_df
    .filter(col("status") == "FAILED")
)

# ==========================================================
# Analytics 4 : Top Products
# ==========================================================

top_products = (
    json_df
    .groupBy("product")
    .count()
)

# ==========================================================
# Console Output : Revenue
# ==========================================================

query1 = (
    city_revenue.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)
    .option("numRows", 20)
    .start()
)

# ==========================================================
# Console Output : Orders Per Minute
# ==========================================================

query2 = (
    orders_per_minute.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)
    .option("numRows", 20)
    .start()
)

# ==========================================================
# Console Output : Failed Orders
# ==========================================================

query3 = (
    failed_orders.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", False)
    .start()
)

# ==========================================================
# Console Output : Product Count
# ==========================================================

query4 = (
    top_products.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .option("numRows", 20)
    .start()
)

# ==========================================================
# Save Revenue to Parquet
# ==========================================================

query5 = (
    city_revenue.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "./output/city_revenue")
    .option("checkpointLocation", "./checkpoint/city_revenue")
    .start()
)

# ==========================================================
# Save Orders Per Minute to Parquet
# ==========================================================

query6 = (
    orders_per_minute.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "./output/orders_per_minute")
    .option("checkpointLocation", "./checkpoint/orders_per_minute")
    .start()
)

# ==========================================================
# Wait
# ==========================================================

spark.streams.awaitAnyTermination()