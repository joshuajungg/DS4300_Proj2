# The pipeline image: Spark 3.5 + Iceberg + the S3A connector, plus the Python libraries
# extract/extract.py needs. Trimmed from the class lab's image (lakehouse/intro-DE-floci/spark):
# no Jupyter, AWS CLI or JDBC driver, since the pipeline doesn't use them.
FROM python:3.10-bookworm

# Spark only needs a headless JRE.
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl openjdk-17-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Spark itself comes from the pyspark package, which bundles the full runtime.
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark
ENV SPARK_MAJOR_VERSION=3.5
ENV ICEBERG_VERSION=1.9.2
# The project folder is mounted read-only, so don't try to write .pyc files into it.
ENV PYTHONDONTWRITEBYTECODE=1

# Iceberg for Spark, and the AWS bundle: S3FileIO plus the SigV4 signer Glue's Iceberg REST
# endpoint requires.
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# S3A connector, for reading the raw files (s3a://p2-lake/raw/...). 3.3.4 matches the Hadoop
# client bundled with pyspark 3.5.2, and 1.12.262 is the AWS SDK it was built against.
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    -o ${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar

COPY spark-defaults.conf log4j2.properties ${SPARK_HOME}/conf/

WORKDIR /project
