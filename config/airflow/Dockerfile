FROM spark:3.5.9-java17-python3 AS spark-runtime

FROM apache/airflow:3.3.2-python3.10

COPY --from=spark-runtime /opt/spark /opt/spark
COPY --from=spark-runtime /opt/java/openjdk /opt/java/openjdk

ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark
ENV PATH="${JAVA_HOME}/bin:${SPARK_HOME}/bin:${PATH}"

RUN java -version && spark-submit --version