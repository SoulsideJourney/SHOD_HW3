FROM apache/airflow:2.10.2-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
ENV JAVA_HOME=/usr/lib/jvm/default-java

RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" pyspark==4.3.0 "pandas>=2.2.0"