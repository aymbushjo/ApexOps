from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# Initialize the Spark session
spark = SparkSession.builder \
    .appName("ApexOpsSparkTest") \
    .getOrCreate()

# Reduce unnecessary terminal logging
spark.sparkContext.setLogLevel("ERROR")

# Create a small DataFrame
data = [
    ("extract", "SUCCESS"),
    ("transform", "FAILED"),
    ("load", "SKIPPED")
]

df = spark.createDataFrame(
    data,
    ["task_name", "status"]
)

# Display the entire DataFrame
print("All tasks:")
df.show()

# Filter failed tasks
failed_tasks = df.filter(col("status") == "FAILED")

print("Failed tasks:")
failed_tasks.show()

# Count failed tasks
print("Total failed tasks:", failed_tasks.count())

# Stop the Spark session
spark.stop()