FROM apache/spark:3.5.10-python3

USER root

ARG ICEBERG_VERSION=1.6.0
ARG SPARK_MINOR=3.5.10
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG MAVEN=https://repo1.maven.org/maven2

# Iceberg runtime + AWS bundle (S3FileIO) + Spark Kafka connector jars.
RUN set -eux; \
    curl -fsSL -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar; \
    curl -fsSL -o /opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar; \
    curl -fsSL -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-${SPARK_MINOR}.jar \
      ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_MINOR}/spark-sql-kafka-0-10_2.12-${SPARK_MINOR}.jar; \
    curl -fsSL -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-${SPARK_MINOR}.jar \
      ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_MINOR}/spark-token-provider-kafka-0-10_2.12-${SPARK_MINOR}.jar; \
    curl -fsSL -o /opt/spark/jars/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
      ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar; \
    curl -fsSL -o /opt/spark/jars/commons-pool2-2.11.1.jar \
      ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    ls -lh /opt/spark/jars/iceberg* /opt/spark/jars/*kafka* /opt/spark/jars/commons-pool2*

# dbt-spark (session method) + pyspark for the dbt-runner / maintenance container.
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
      "dbt-core==1.9.11" \
      "dbt-spark[session]==1.9.3" \
      "pyspark==3.5.3"

# Default Spark configuration used by dbt-spark `session` connections and any
# interactive spark-submit. Values target the Docker Compose network.
RUN cat > /opt/spark/conf/spark-defaults.conf <<'EOF'
spark.master                                         local[2]
spark.sql.extensions                                 org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.local                              org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.local.type                         rest
spark.sql.catalog.local.uri                          http://iceberg-rest:8181
spark.sql.catalog.local.warehouse                    s3://warehouse/
spark.sql.catalog.local.io-impl                      org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.local.s3.endpoint                  http://minio:9000
spark.sql.catalog.local.s3.path-style-access         true
spark.sql.defaultCatalog                             local
spark.sql.shuffle.partitions                         4
spark.sql.session.timeZone                           UTC
spark.ui.enabled                                     false
EOF

ENV PYTHONPATH=/opt/app/src:/opt/spark/python
WORKDIR /opt/app
