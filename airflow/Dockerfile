FROM apache/airflow:3.3.1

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