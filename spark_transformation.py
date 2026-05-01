from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, round, upper
from pyspark.sql.types import StructType, StructField, StringType, DoubleType,IntegerType,LongType

# Initialize Spark
spark = (
    SparkSession.builder
    .appName("RetailSalesTransformations")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Kafka connection
bootstrap_servers = "pkc-921jm.us-east-2.aws.confluent.cloud:9092"
topic = "sales_topic"

df_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("subscribe", topic)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username='LQDOQU5I6GBZW3QZ' password='cfltXnxrKP9My4a2IZr5r9u8UJoY/o9Yip3mHTuhsGmJwBus8QFnF5z1tHsbCBaQ';")
    .option("startingOffsets", "latest")
    .load()
)

# Define schema for retail data

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("product", StringType()),
    StructField("category", StringType()),
    StructField("price", DoubleType()),
    StructField("quantity", IntegerType()),
    StructField("region", StringType()),
    StructField("timestamp", LongType())  # Unix timestamp
])


# Parse Kafka JSON messages
df = (
    df_raw.selectExpr("CAST(value AS STRING)")
          .select(from_json(col("value"), schema).alias("data"))
          .select("data.*")
)

# Transformations
transformed_df = (
    df
    # Standardize category names
    .withColumn("category", upper(col("category")))
    
    # Filter out transactions below $10
    .filter(col("price") >= 10)
    
    # Add 8% tax and 5% discount columns
    .withColumn("tax", round(col("price") * 0.08, 2))
    .withColumn("discount", round(col("price") * 0.05, 2))
    
    # Compute total after tax and discount
    .withColumn("total_with_tax", round(col("price") + col("tax") - col("discount"), 2))
)

# Output the transformed stream
query = (
    transformed_df.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", False)
    .start()
)

query.awaitTermination()



