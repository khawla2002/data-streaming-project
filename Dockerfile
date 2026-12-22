# One image for everything we write in Python: producers, Spark jobs, ML, dashboard.
FROM python:3.11.11-slim-bookworm

# Spark needs Java
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt constraints.txt ./
RUN pip install --no-cache-dir -r requirements.txt -c constraints.txt

# Bake the Spark-Kafka connector into the image, so Spark jobs need no --packages flag
RUN echo 'print("connector downloaded")' > /tmp/noop.py \
 && spark-submit --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /tmp/noop.py \
 && cp /tmp/ivy/jars/*.jar "$(python -c 'import pyspark; print(pyspark.__path__[0])')/jars/" \
 && rm -rf /tmp/ivy /tmp/noop.py

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app TZ=UTC
CMD ["sleep", "infinity"]
