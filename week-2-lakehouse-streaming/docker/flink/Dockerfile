FROM flink:1.20.0-scala_2.12-java17

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
 && ln -sf /usr/bin/python3 /usr/bin/python \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir apache-flink==1.20.0

ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/flink/lib && for jar in \
      org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar \
      org/apache/flink/flink-sql-avro-confluent-registry/1.20.0/flink-sql-avro-confluent-registry-1.20.0.jar \
      org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar; \
    do curl -fsSLO "$MAVEN/$jar"; done \
 && mkdir -p /opt/flink/plugins/s3-fs-presto \
 && cp /opt/flink/opt/flink-s3-fs-presto-1.20.0.jar /opt/flink/plugins/s3-fs-presto/ \
 && chown -R flink:flink /opt/flink/lib /opt/flink/plugins

COPY week-2-lakehouse-streaming/pipelines/src /opt/pipelines
ENV PYTHONPATH=/opt/pipelines
USER flink
