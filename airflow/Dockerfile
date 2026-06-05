FROM apache/airflow:2.7.3-python3.10

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    gcc libpq-dev curl default-libmysqlclient-dev pkg-config \
    openjdk-17-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sfn "$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" /opt/java-home

# PySpark / spark-submit requires a JDK/JRE on PATH and JAVA_HOME
ENV JAVA_HOME=/opt/java-home

USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt