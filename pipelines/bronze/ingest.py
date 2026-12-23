import sys

from uuid import UUID
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Define the expected incident metadata schema
METADATA_SCHEMA = """
    incident_id STRING,
    repository_url STRING,
    commit_sha STRING,
    submitted_at STRING,
    status STRING,
    original_filename STRING,
    log_size_bytes LONG,
    log_sha256 STRING
"""


def ingest_incident(spark, incident_id):

    # Validate and normalize the incident identifier
    incident_id = str(UUID(incident_id))

    # Define input and output locations
    input_path = f"/workspace/incoming/{incident_id}"
    output_path = f"/workspace/bronze/{incident_id}"

    # Read the incident metadata
    metadata = (
        spark.read
        .schema(METADATA_SCHEMA)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .json(f"{input_path}/metadata.json")
    )

    # Read the original log as binary data
    logs = (
        spark.read
        .format("binaryFile")
        .load(f"{input_path}/execution.log")
    )

    # Calculate the actual file size and hash
    logs = logs.select(
        F.col("length").alias("observed_size"),
        F.sha2("content", 256).alias("observed_sha256"),
        F.base64("content").alias("raw_log_base64")
    )

    # Retrieve metadata and observed evidence properties
    records = metadata.collect()

    if len(records) != 1:
        raise ValueError("Expected one metadata record.")

    expected = records[0]

    observed = logs.select(
        "observed_size",
        "observed_sha256"
    ).first()

    # Verify incident identity
    if expected.incident_id != incident_id:
        raise ValueError("Incident ID mismatch.")

    # Verify that the log has not been modified
    if observed is None:
        raise ValueError("Execution log is missing.")

    if expected.log_size_bytes != observed.observed_size:
        raise ValueError("Log size mismatch.")

    if expected.log_sha256 != observed.observed_sha256:
        raise ValueError("Log integrity verification failed.")

    # Combine metadata with raw evidence
    bronze_df = metadata.crossJoin(logs)

    # Add the Bronze ingestion timestamp
    bronze_df = bronze_df.withColumn(
        "ingested_at",
        F.current_timestamp()
    )

    # Save the Bronze record as JSON
    (
        bronze_df.write
        .mode("errorifexists")
        .option("ignoreNullFields", "false")
        .json(output_path)
    )

    print("Bronze ingestion completed.")
    print("Incident ID:", incident_id)
    print("Output location:", output_path)


if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise ValueError("Provide an incident ID.")

    # Initialize Spark
    spark = (
        SparkSession.builder
        .appName("ApexOpsBronzeIngestion")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        ingest_incident(spark, sys.argv[1])

    finally:
        spark.stop()