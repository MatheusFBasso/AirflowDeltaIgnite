FROM python:3.12-slim-trixie

ARG SPARK_VERSION=4.2.1
ARG HADOOP_VERSION=3
ARG DELTA_VERSION=4.4.0
ARG SPARK_DOWNLOAD_URL=https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

COPY install-jars.sh /tmp/install-jars.sh
RUN apt-get update && apt-get install -y curl default-jre-headless procps && \
    curl -fsSL ${SPARK_DOWNLOAD_URL} -o spark.tgz && \
    tar -xvf spark.tgz -C /opt/ && \
    ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark && \
    rm spark.tgz && \
    sed -i 's/\r$//' /tmp/install-jars.sh && SPARK_HOME=/opt/spark bash /tmp/install-jars.sh && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:${SPARK_HOME}/bin:${SPARK_HOME}/sbin
ENV JAVA_HOME=/usr/lib/jvm/default-java

# delta-spark 4.4.0 caps pyspark at 4.2.0, the release it was built on; --no-deps keeps the 4.2.1 patch release
RUN pip install --no-cache-dir pyspark==${SPARK_VERSION} jupyterlab && \
    pip install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION}

COPY conf ${SPARK_HOME}/conf
COPY conf/log4j2.properties ${SPARK_HOME}/conf/log4j2.properties
COPY entrypoint.sh /entrypoint.sh
COPY with-metastore.sh ${SPARK_HOME}/bin/with-metastore
COPY etl/common/resources.py /opt/spark/resources.py

RUN sed -i 's/\r$//' /entrypoint.sh ${SPARK_HOME}/bin/with-metastore ${SPARK_HOME}/conf/spark-env.sh && \
    chmod +x /entrypoint.sh ${SPARK_HOME}/bin/with-metastore