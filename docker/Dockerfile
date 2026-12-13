FROM eclipse-temurin:11-jdk-jammy

ENV DEBIAN_FRONTEND=noninteractive
ENV HADOOP_VERSION=3.3.6
ENV SPARK_VERSION=3.5.3
ENV HADOOP_HOME=/opt/hadoop
ENV SPARK_HOME=/opt/spark
ENV HADOOP_CONF_DIR=${HADOOP_HOME}/etc/hadoop
ENV SPARK_CONF_DIR=${SPARK_HOME}/conf
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH=${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${SPARK_HOME}/bin:${SPARK_HOME}/sbin
ENV PYTHONPATH=${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j-0.10.9.7-src.zip
ENV PYSPARK_PYTHON=python3

RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    curl \
    procps \
    python3 \
    python3-pip \
    python3-dev \
    ssh \
    && rm -rf /var/lib/apt/lists/*

# Download Hadoop and verify its SHA-512 before extracting. Retries resume partial downloads.
RUN cd /tmp \
    && url="https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
    && file="hadoop-${HADOOP_VERSION}.tar.gz" \
    && curl -fL --retry 10 --retry-all-errors --retry-delay 5 --connect-timeout 30 --continue-at - -o "$file" "$url" \
    && curl -fL --retry 10 --retry-all-errors --retry-delay 5 -o "$file.sha512" "$url.sha512" \
    && sum=$(tr -d ' \n\r' < "$file.sha512" | grep -oiE '[0-9a-f]{128}' | head -n 1) \
    && echo "$sum  $file" | sha512sum -c - \
    && tar -xzf "$file" -C /opt \
    && ln -s "/opt/hadoop-${HADOOP_VERSION}" "${HADOOP_HOME}" \
    && rm "$file" "$file.sha512"

# Same for Spark.
RUN cd /tmp \
    && url="https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
    && file="spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
    && curl -fL --retry 10 --retry-all-errors --retry-delay 5 --connect-timeout 30 --continue-at - -o "$file" "$url" \
    && curl -fL --retry 10 --retry-all-errors --retry-delay 5 -o "$file.sha512" "$url.sha512" \
    && sum=$(tr -d ' \n\r' < "$file.sha512" | grep -oiE '[0-9a-f]{128}' | head -n 1) \
    && echo "$sum  $file" | sha512sum -c - \
    && tar -xzf "$file" -C /opt \
    && ln -s "/opt/spark-${SPARK_VERSION}-bin-hadoop3" "${SPARK_HOME}" \
    && rm "$file" "$file.sha512"

COPY requirements.txt /tmp/requirements.txt

RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

COPY docker/config/core-site.xml ${HADOOP_CONF_DIR}/core-site.xml
COPY docker/config/hdfs-site.xml ${HADOOP_CONF_DIR}/hdfs-site.xml
COPY docker/config/yarn-site.xml ${HADOOP_CONF_DIR}/yarn-site.xml
COPY docker/config/mapred-site.xml ${HADOOP_CONF_DIR}/mapred-site.xml
COPY docker/config/spark-defaults.conf ${SPARK_CONF_DIR}/spark-defaults.conf
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh

# strip Windows line endings, otherwise the script fails with 'bash\r: not found'
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh \
    && chmod +x /usr/local/bin/entrypoint.sh \
    && mkdir -p /hadoop/dfs/name /hadoop/dfs/data /opt/spark/spark-events /workspace

WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]