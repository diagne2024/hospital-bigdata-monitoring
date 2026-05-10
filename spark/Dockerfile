# Image officielle Apache Spark avec Python intégré (Java 17, Scala 2.13)
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# ── Outils système ─────────────────────────────────────────────────────────────
RUN apt-get update -qq \
    && apt-get install -y --no-install-recommends curl python3-pip python3-venv \
    && rm -rf /var/lib/apt/lists/*

# ── Venv isolé (Python système Ubuntu est protégé PEP 668) ────────────────────
RUN python3 -m venv /opt/spark-venv

ENV PATH="/opt/spark-venv/bin:$PATH"
ENV PYSPARK_PYTHON="/opt/spark-venv/bin/python3"
ENV PYSPARK_DRIVER_PYTHON="/opt/spark-venv/bin/python3"

# ── Dépendances Python ─────────────────────────────────────────────────────────
RUN pip install --no-cache-dir \
    psycopg2-binary==2.9.9 \
    boto3==1.34.0

# ── JARs Kafka + MinIO + PostgreSQL ───────────────────────────────────────────
# Spark 3.5.x → kafka connector 0-10, Scala 2.12
ENV JARS="/opt/spark/jars"

RUN curl -fL -o ${JARS}/spark-sql-kafka-0-10_2.12-3.5.3.jar \
        "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar" \
 && curl -fL -o ${JARS}/kafka-clients-3.4.1.jar \
        "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" \
 && curl -fL -o ${JARS}/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
        "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar" \
 && curl -fL -o ${JARS}/commons-pool2-2.12.0.jar \
        "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar" \
 && curl -fL -o ${JARS}/hadoop-aws-3.3.4.jar \
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar" \
 && curl -fL -o ${JARS}/aws-java-sdk-bundle-1.12.262.jar \
        "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
 && curl -fL -o ${JARS}/postgresql-42.7.3.jar \
        "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"

WORKDIR /app
COPY streaming_job.py .

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[2]", \
     "--conf", "spark.sql.streaming.checkpointLocation=/tmp/spark-checkpoints", \
     "streaming_job.py"]
