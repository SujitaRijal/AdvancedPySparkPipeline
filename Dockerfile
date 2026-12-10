FROM apache/airflow:3.0.6

USER root

RUN apt-get update && \
    apt-get install -y openjdk-17-jdk && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

USER airflow

COPY requirements.txt /requirements.txt
COPY requirements-dev.txt /requirements-dev.txt


RUN pip install --no-cache-dir -r /requirements.txt \
    && pip install --no-cache-dir -r /requirements-dev.txt