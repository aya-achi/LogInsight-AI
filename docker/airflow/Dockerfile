FROM apache/airflow:3.3.2-python3.12

USER root

ARG SPARK_VERSION=3.5.5
ARG SPARK_PACKAGE=spark-${SPARK_VERSION}-bin-hadoop3

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        ca-certificates \
        curl \
        openjdk-17-jre-headless \
        procps \
        tar \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSLo "/tmp/${SPARK_PACKAGE}.tgz" \
        "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_PACKAGE}.tgz" \
    && curl -fsSLo "/tmp/${SPARK_PACKAGE}.tgz.sha512" \
        "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_PACKAGE}.tgz.sha512" \
    && cd /tmp \
    && sha512sum -c "${SPARK_PACKAGE}.tgz.sha512" \
    && tar -xzf "${SPARK_PACKAGE}.tgz" -C /opt \
    && rm -f "/tmp/${SPARK_PACKAGE}.tgz" "/tmp/${SPARK_PACKAGE}.tgz.sha512" \
    && ln -s "/opt/${SPARK_PACKAGE}" /opt/spark \
    && mkdir -p /opt/airflow/hadoop-conf \
    && chown -R airflow:root /opt/${SPARK_PACKAGE} /opt/airflow/hadoop-conf

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV HADOOP_CONF_DIR=/opt/airflow/hadoop-conf
ENV PATH=/opt/spark/bin:/opt/spark/sbin:${PATH}
ENV AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/opt/airflow/airflow-home/simple_auth_manager_passwords.json.generated

COPY --chown=airflow:root conf/core-site.xml /opt/airflow/hadoop-conf/core-site.xml
COPY --chown=airflow:root conf/hdfs-site.xml /opt/airflow/hadoop-conf/hdfs-site.xml
COPY requirements.txt /tmp/requirements.txt

USER airflow

RUN pip install --no-cache-dir -r /tmp/requirements.txt

# drain3 0.9.11 epingle cachetools==4.2.1, incompatible avec les contraintes
# Airflow (cachetools 7.x). drain3 n'utilise cachetools que si max_clusters
# est defini (LRUCache, API inchangee) : installation sans dependances.
RUN pip install --no-cache-dir --no-deps drain3==0.9.11
