# Use the latest LTS Ubuntu as a base
FROM ubuntu:24.04

# Avoid prompts during installation
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    wget \
    python3 \
    python3-pip \
    openjdk-17-jdk \
    scala \
    pipx \
    && rm -rf /var/lib/apt/lists/* \
    && pipx install poetry 

WORKDIR /home/ubuntu
RUN wget https://dlcdn.apache.org/spark/spark-4.1.1/spark-4.1.1-bin-hadoop3.tgz && \
tar -xvzf spark-4.1.1-bin-hadoop3.tgz

ENV PATH="/root/.local/bin:$PATH"
# export SPARK_HOME='/spark-4.1.1-bin-hadoop3'
ENV SPARK_HOME='/home/ubuntu/spark-4.1.1-bin-hadoop3'
# export PATH=$SPARK_HOME/bin:$PATH
ENV PATH=$SPARK_HOME/bin:$PATH
# export PYTHONPATH=$SPARK_HOME/python:$PYTHONPATH
ENV PYTHONPATH=$SPARK_HOME/python:$PYTHONPATH

# export PYTHONPATH=/root/.local/bin/python:$PYTHONPATH

RUN chmod 777 spark-4.1.1-bin-hadoop3 && chmod -R 777 spark-4.1.1-bin-hadoop3

# WORKDIR /home/ubuntu/spark-4.1.1-bin-hadoop3/python

# COPY stream.py /app/stream.py
COPY stream_start.sh /app/stream_start.sh
WORKDIR /app

# CMD ["sh", "/app/stream_start.sh"]

# Set default command
CMD ["sleep", "10000"]


