# Use our existing Spark image as the source
FROM amd64/spark:4.1.4-python3 AS spark

# Use Airflow as the base image
FROM apache/airflow:3.4.1-python3.12

# Switch to root to install Java
USER root

# Install the Java runtime required by Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# Copy Spark from the Spark image
COPY --from=spark /opt/spark /opt/spark

# Configure environment variables
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3

# Return to the non-root Airflow user
USER airflow