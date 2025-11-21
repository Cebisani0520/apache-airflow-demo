# Ultra minimal Spark job (no imports that might cause issues)
from pyspark.sql import SparkSession

print("Starting ultra minimal Spark job")

# Create a minimal SparkSession
spark = (
    SparkSession.builder.appName("minimal")
    .master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.memory", "512m")
    .getOrCreate()
)

# Create a simple dataframe and save it (no file reading)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

schema = StructType(
    [StructField("name", StringType(), True), StructField("score", IntegerType(), True)]
)

# Create a tiny dataframe in memory
data = [("Alice", 10), ("Bob", 20), ("Charlie", 15)]
df = spark.createDataFrame(data, schema)

# Write to CSV in /tmp
print("Writing test data...")
output_path = "/tmp/transformed.csv"
df.coalesce(1).write.mode("overwrite").option("header", "true").csv(output_path)

print("Job completed successfully")
spark.stop()
