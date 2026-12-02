FROM apache/airflow:2.10.5-python3.11

# --- Java (needed by PySpark) ------------------------------------------------
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless curl procps \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# --- Hadoop S3A connector so Spark can read/write the S3 data lake (s3a://) -------------
# Versions match the Hadoop 3.3.4 client bundled with PySpark 3.5.x
RUN mkdir -p /opt/spark-jars \
 && curl -fsSL -o /opt/spark-jars/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSL -o /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
