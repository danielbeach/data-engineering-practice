FROM ubuntu:24.04

ARG SPARK_VERSION=3.5.3

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jdk-headless wget ca-certificates vim python3 python3-pip && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

RUN wget -q https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz && \
    tar xf spark-${SPARK_VERSION}-bin-hadoop3.tgz && \
    mv spark-${SPARK_VERSION}-bin-hadoop3/ /usr/local/spark && \
    ln -s /usr/local/spark /spark && \
    rm spark-${SPARK_VERSION}-bin-hadoop3.tgz

WORKDIR /app
COPY . /app

RUN pip3 install --no-cache-dir --break-system-packages -r requirements.txt

ENV PYSPARK_PYTHON=python3
