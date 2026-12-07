FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /opt/delta /lake && chown airflow:0 /lake && \
    curl -fLsS --retry 3 https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar -o /opt/delta/delta.jar && \
    curl -fLsS --retry 3 https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar -o /opt/delta/storage.jar
USER airflow
RUN pip install --no-cache-dir apache-airflow==2.10.5 pyspark==3.5.3 duckdb==1.4.3
ENV SPARK_LOCAL_IP=127.0.0.1 AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER=/project/dags
