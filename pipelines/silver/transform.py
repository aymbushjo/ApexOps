import sys
import json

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


# Generate structured investigation input for the LLM
def generate_llm_input(saved, incident_id, output_path):

    # Define limits for the LLM context
    max_errors = 12
    context_radius = 3
    max_line_length = 1000

    # Identify explicitly classified errors
    error_condition = F.col("is_error") == True

    # Identify potential errors in unrecognized log formats
    possible_error_condition = (
        (F.col("level") == "UNKNOWN")
        & F.col("raw_line").rlike(
            r"(?i)\b(error|critical|fatal|failed|failure|exception|traceback)\b"
            r"|\b\w+(?:Error|Exception)\b"
        )
    )

    # Calculate investigation statistics
    statistics = saved.agg(

        F.count("*").alias("total_log_records"),

        F.count(
            F.when(error_condition, 1)
        ).alias("error_count"),

        F.count(
            F.when(possible_error_condition, 1)
        ).alias("possible_error_count"),

        F.count(
            F.when(F.col("parse_status") == "unparsed", 1)
        ).alias("unparsed_count")

    ).first()

    # Select confirmed errors and potential error signals
    error_records = saved.filter(
        error_condition | possible_error_condition
    ).select("line_number")

    total_signals = (
        statistics["error_count"]
        + statistics["possible_error_count"]
    )

    # Preserve early and late errors if there are too many
    if total_signals > max_errors:

        first_errors = (
            error_records
            .orderBy("line_number")
            .limit(6)
            .collect()
        )

        last_errors = (
            error_records
            .orderBy(F.col("line_number").desc())
            .limit(6)
            .collect()
        )

        selected_errors = first_errors + last_errors

    else:

        selected_errors = (
            error_records
            .orderBy("line_number")
            .limit(max_errors)
            .collect()
        )

    # Extract unique error line numbers
    error_lines = sorted({
        row["line_number"]
        for row in selected_errors
    })

    # Build a condition for selecting surrounding log lines
    context_condition = F.lit(False)

    for line_number in error_lines:

        context_condition = context_condition | (
            F.col("line_number").between(
                line_number - context_radius,
                line_number + context_radius
            )
        )

    # If no errors are detected, preserve a small log sample
    if not error_lines:

        context_condition = (
            (F.col("line_number") <= 5)
            | (
                F.col("line_number")
                > statistics["total_log_records"] - 5
            )
        )

    # Extract relevant log context
    context = (
        saved
        .filter(context_condition)
        .orderBy("line_number")
        .select(
            "line_number",
            "level",
            "is_error",
            "parse_status",

            F.substring(
                "raw_line",
                1,
                max_line_length
            ).alias("raw_line"),

            (
                F.length("raw_line") > max_line_length
            ).alias("truncated")
        )
        .collect()
    )

    # Retrieve repository information
    metadata = saved.select(
        "repository_url",
        "commit_sha"
    ).first()

    if metadata is None:
        raise ValueError("No Silver log records found.")

    # Construct the final investigation input
    llm_input = {

        "incident_id": incident_id,

        "repository_url": metadata["repository_url"],

        "commit_sha": metadata["commit_sha"],

        "total_log_records": statistics["total_log_records"],

        "error_count": statistics["error_count"],

        "possible_error_count": statistics["possible_error_count"],

        "unparsed_count": statistics["unparsed_count"],

        "selected_error_lines": error_lines,

        "error_selection_truncated": (
            total_signals > max_errors
        ),

        "log_context": [
            row.asDict() for row in context
        ]
    }

    # Define the LLM input output path
    llm_path = Path(output_path) / "_llm_input.json"

    temporary_path = (
        Path(output_path) / "_llm_input.json.tmp"
    )

    # Prepare the JSON before publishing it
    temporary_path.write_text(
        json.dumps(
            llm_input,
            indent=4,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    temporary_path.replace(llm_path)

    print("LLM input generated successfully.")
    print("LLM input location:", llm_path)

    return llm_input


# Perform Silver transformation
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
        F.regexp_replace(
            "log_text",
            r"(?:\r\n|\n|\r)\z",
            ""
        )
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
        F.expr(
            "try_cast(timestamp_raw AS TIMESTAMP_NTZ)"
        )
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

    # Extract messages and preserve unrecognized lines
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
        F.col("level").isin(
            "ERROR",
            "CRITICAL",
            "FATAL"
        )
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

    # Save the complete structured dataset as Parquet
    (
        silver.write
        .mode("errorifexists")
        .parquet(output_path)
    )

    # Read the stored Silver dataset
    saved = spark.read.parquet(output_path)

    # Generate the final LLM-ready investigation evidence
    llm_input = generate_llm_input(
        saved,
        incident_id,
        output_path
    )

    # Display Silver transformation results
    print("Silver transformation completed.")

    print(
        "Total log records:",
        llm_input["total_log_records"]
    )

    print(
        "Error records:",
        llm_input["error_count"]
    )

    print(
        "Possible error records:",
        llm_input["possible_error_count"]
    )

    # Display log-level distribution
    saved.groupBy("level").count().show()

    print("Output location:", output_path)


# Execute the Silver pipeline
if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise ValueError("Provide an incident ID.")

    # Initialize Spark
    spark = (
        SparkSession.builder
        .appName("ApexOpsSilverTransformation")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        transform_incident(
            spark,
            sys.argv[1]
        )

    finally:

        spark.stop()