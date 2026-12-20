# Spark 3.5 + Delta Lake + S3A (MinIO) + Kafka + JDBC, with the Python libs used by the jobs.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu AS spark

USER root
ARG MAVEN=https://repo1.maven.org/maven2

# Jars are baked in so jobs start without downloading anything.
ADD ${MAVEN}/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
    ${MAVEN}/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
    ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# spark-defaults.conf is mounted by docker/spark.yml (no rebuild needed to tune it)
ENV PYTHONPATH=/opt/jobs PYSPARK_PYTHON=python3
WORKDIR /opt/jobs
USER spark

# Airflow on top of the Spark image: the DAG submits jobs with the exact same Spark setup.
# Airflow lives in its own venv so its pinned deps never clash with the job libraries.
FROM spark AS airflow
USER root
ARG AIRFLOW_VERSION=2.10.5
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/airflow-venv \
 && /opt/airflow-venv/bin/pip install --no-cache-dir "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.10.txt" \
 && mkdir -p /opt/airflow && chown spark /opt/airflow
# venv appended (not prepended) so python3 stays the system Python used by Spark jobs
ENV AIRFLOW_HOME=/opt/airflow PYSPARK_PYTHON=/usr/bin/python3 PYSPARK_DRIVER_PYTHON=/usr/bin/python3 \
    PATH=${PATH}:/opt/airflow-venv/bin
USER spark
