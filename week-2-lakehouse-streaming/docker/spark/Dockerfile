FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && for jar in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar \
      org/apache/iceberg/iceberg-aws-bundle/1.7.1/iceberg-aws-bundle-1.7.1.jar \
      org/apache/spark/spark-connect_2.12/3.5.3/spark-connect_2.12-3.5.3.jar \
      org/apache/spark/spark-avro_2.12/3.5.3/spark-avro_2.12-3.5.3.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
      io/openlineage/openlineage-spark_2.12/1.26.0/openlineage-spark_2.12-1.26.0.jar; \
    do curl -fsSLO "$MAVEN/$jar"; done

COPY week-2-lakehouse-streaming/docker/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY week-2-lakehouse-streaming/docker/spark/entrypoint.sh /opt/entrypoint.sh
RUN chmod +x /opt/entrypoint.sh \
 && mkdir -p /tmp/spark-events /opt/spark/checkpoints \
 && chown -R spark:spark /tmp/spark-events /opt/spark/checkpoints

USER spark
ENV SPARK_NO_DAEMONIZE=true
EXPOSE 15002 4040
ENTRYPOINT ["/opt/entrypoint.sh"]
