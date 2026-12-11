# Spark 3.5.5 (Scala 2.12, Hadoop 3.3.4 client, Java 17, Python 3.10) + Iceberg (Glue/S3FileIO via the AWS bundle) and S3A jars.
FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

ARG ICEBERG_VERSION=1.7.1
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_V1_VERSION=1.12.262
ARG MAVEN=https://repo1.maven.org/maven2

USER root
# Jars go straight into Spark's classpath, so nothing is downloaded at run time.
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
 && curl -fsSLO ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
 && curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
 && curl -fsSLO ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar \
 && pip3 install --no-cache-dir tomli==2.0.1

USER spark
WORKDIR /app
COPY spark/jobs/ /app/jobs/
# 4 cores / 3 GB heap: more parallel Parquet writers ran out of heap on the 15M-row fsds_num table.
CMD ["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "3g", "/app/jobs/silver.py"]
