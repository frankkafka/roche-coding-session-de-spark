"""
Roche Coding Session - PySpark Solution
---------------------------------------
This script performs a scalable ETL process using Apache Spark:
1. Reads user and order data from CSVs
2. Performs an inner join on 'user_id'
3. Adds an 'order_category' column based on 'amount'
4. Writes the final dataset in Parquet format

Author: Arun Kumar Sathiya Moorthy
Date: 2025-10-28
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pathlib import Path

def main():
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("RocheDataPipelineSpark") \
        .getOrCreate()

    # Define paths
    users_path = "data/raw/users.csv"
    orders_path = "data/raw/orders.csv"
    output_path = "data/processed/user_orders_parquet"

    # Extract: Read CSV files
    users_df = spark.read.csv(users_path, header=True, inferSchema=True)
    orders_df = spark.read.csv(orders_path, header=True, inferSchema=True)

    # Transform: Join and enrich data
    merged_df = users_df.join(orders_df, on="user_id", how="inner")
    merged_df = merged_df.withColumn(
        "order_category",
        when(col("amount") >= 100, "High").otherwise("Low")
    )

    # Ensure output directory exists
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    # Load: Write the merged dataset to Parquet
    merged_df.write.mode("overwrite").parquet(output_path)

    print(f"Successfully wrote merged data to {output_path}")

    # Stop the Spark session
    spark.stop()

if __name__ == "__main__":
    main()
