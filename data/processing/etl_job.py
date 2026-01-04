from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand, expr
import os

def generate_training_data(output_path):
    spark = SparkSession.builder \
        .appName("SupplyChainDataGen") \
        .getOrCreate()

    print("Generating synthetic training data...")
    
    # Generate synthetic DataFrame
    # Simulating 10,000 historical orders
    df = spark.range(0, 10000).select(
        col("id").alias("order_id"),
        (rand() * 50).cast("int").alias("store_id"),
        (rand() * 100).cast("int").alias("product_id"),
        (rand() * 20).cast("int").alias("quantity"),
        expr("date_sub(current_date(), cast(rand()*365 as int))").alias("order_date")
    )

    # Simple feature engineering: aggregate daily demand per store
    daily_demand = df.groupBy("store_id", "order_date") \
        .sum("quantity") \
        .withColumnRenamed("sum(quantity)", "daily_demand")

    print(f"Saving data to {output_path}...")
    daily_demand.write.mode("overwrite").parquet(output_path)
    
    spark.stop()

if __name__ == "__main__":
    # In a real setup, this path would be a shared volume or S3
    OUTPUT_PATH = "/opt/airflow/data/training_data.parquet"
    generate_training_data(OUTPUT_PATH)

