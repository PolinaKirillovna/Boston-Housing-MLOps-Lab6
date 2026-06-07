FROM python:3.12-slim-bookworm
LABEL authors="thedpk"

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PYSPARK_PYTHON=python3

# Pin the spark-cassandra-connector to match Spark 3.5 / Scala 2.12.
ENV CASSANDRA_CONNECTOR_VERSION=3.5.1

WORKDIR /app

# Java runtime is required by Spark; curl fetches the connector jar.
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    procps \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# Bake the spark-cassandra-connector assembly jar into PySpark's jars dir so it
# is on the classpath at runtime (no Ivy/Maven resolution on every job run).
RUN JARS_DIR="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && curl -fSL -o "$JARS_DIR/spark-cassandra-connector-assembly_2.12-${CASSANDRA_CONNECTOR_VERSION}.jar" \
       "https://repo1.maven.org/maven2/com/datastax/spark/spark-cassandra-connector-assembly_2.12/${CASSANDRA_CONNECTOR_VERSION}/spark-cassandra-connector-assembly_2.12-${CASSANDRA_CONNECTOR_VERSION}.jar"

# Make the project root importable so scripts in subdirs (e.g. scripts/) can `import src`.
ENV PYTHONPATH=/app

COPY . .

CMD ["python", "main.py"]
