FROM apache/airflow:3.3.1

# Instalacja Javy wymaga uprawnień root
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Sprawdzenie instalacji Javy podczas budowania obrazu
RUN java -version \
    && test -x "${JAVA_HOME}/bin/java"

# Powrót do użytkownika Airflow
USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==3.3.1" \
    pyspark \
    apache-airflow-providers-fab \
    apache-airflow-providers-celery \
    apache-airflow-providers-openlineage \
    apache-airflow-providers-amazon \
    apache-airflow-providers-cncf-kubernetes \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-3.12.txt"
