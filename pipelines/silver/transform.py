import sys

from uuid import UUID
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Pattern for timestamp, log level, and message
LOG_PATTERN = (
    r"(?i)^"
    r"(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?)"
    r"\s+"
    r"(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)"
    r"(?:\s+(.*))?$"
)


def transform_incident(spark, incident_id):

    # Validate incident ID
    incident_id = str(UUID(incident_id))

    # Define input and output paths
    input_path = f"/workspace/bronze/{incident_id}"
    output_path = f"/workspace/silver/{incident_id}"

    # Check whether Bronze ingestion completed
    if not (Path(input_path) / "_SUCCESS").is_file():
        raise ValueError("Bronze ingestion is incomplete.")

    # Read the Bronze JSON dataset
    bronze = spark.read.json(input_path)

    # Verify the expected incident record
    records = bronze.select("incident_id").collect()

    if len(records) != 1 or records[0].incident_id != incident_id:
        raise ValueError("Unexpected Bronze incident records.")

    # Decode the Base64 log into text
    decoded = bronze.withColumn(
        "log_text",
        F.decode(
            F.unbase64("raw_log_base64"),
            "UTF-8"
        )
    )

    # Remove the final line delimiter, if present
    decoded = decoded.withColumn(
        "log_text",
        F.regexp_replace("log_text", r"(?:\r\n|\n|\r)\z", "")
    )

    # Split the log into individual lines
    lines = decoded.select(
        "incident_id",
        "repository_url",
        "commit_sha",
        F.posexplode(
            F.split("log_text", r"\r\n|\n|\r")
        ).alias("line_index", "raw_line")
    )

    # Convert zero-based position to a line number
    lines = lines.withColumn(
        "line_number",
        F.col("line_index") + 1
    )

    # Extract timestamp text
    lines = lines.withColumn(
        "timestamp_raw",
        F.regexp_extract("raw_line", LOG_PATTERN, 1)
    )

    # Extract log level
    lines = lines.withColumn(
        "level_raw",
        F.regexp_extract("raw_line", LOG_PATTERN, 2)
    )

    # Parse timestamps without assuming a source timezone
    lines = lines.withColumn(
        "event_timestamp",
        F.expr("try_cast(timestamp_raw AS TIMESTAMP_NTZ)")
    )

    # Normalize log levels
    lines = lines.withColumn(
        "level",
        F.when(
            F.col("level_raw") == "", "UNKNOWN"
        ).when(
            F.upper("level_raw") == "WARN", "WARNING"
        ).otherwise(
            F.upper("level_raw")
        )
    )

    # Extract messages; preserve unrecognized lines
    lines = lines.withColumn(
        "message",
        F.when(
            F.col("level_raw") == "",
            F.col("raw_line")
        ).otherwise(
            F.regexp_extract("raw_line", LOG_PATTERN, 3)
        )
    )

    # Identify error-level records
    lines = lines.withColumn(
        "is_error",
        F.col("level").isin("ERROR", "CRITICAL", "FATAL")
    )

    # Record whether each line was successfully parsed
    lines = lines.withColumn(
        "parse_status",
        F.when(
            F.col("event_timestamp").isNotNull(),
            "parsed"
        ).otherwise("unparsed")
    )

    # Select the final Silver schema
    silver = lines.select(
        "incident_id",
        "repository_url",
        "commit_sha",
        "line_number",
        "timestamp_raw",
        "event_timestamp",
        "level",
        "message",
        "is_error",
        "parse_status",
        "raw_line"
    )

    # Save the structured dataset
    (
        silver.write
        .mode("errorifexists")
        .parquet(output_path)
    )

    # Read the saved dataset for verification
    saved = spark.read.parquet(output_path)

    print("Silver transformation completed.")
    print("Total log records:", saved.count())
    print("Error records:", saved.filter(F.col("is_error")).count())

    # Display log-level distribution
    saved.groupBy("level").count().show()

    print("Output location:", output_path)


if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise ValueError("Provide an incident ID.")

    spark = (
        SparkSession.builder
        .appName("ApexOpsSilverTransformation")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        transform_incident(spark, sys.argv[1])

    finally:
        spark.stop()