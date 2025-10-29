from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder.appName("CheckParquet").getOrCreate()

# Read Parquet file
df = spark.read.parquet("data/processed/user_orders_parquet")

# Show sample records
df.show(10, truncate=False)

# Stop Spark session
spark.stop()
