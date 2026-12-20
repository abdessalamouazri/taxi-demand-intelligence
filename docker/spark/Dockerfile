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
