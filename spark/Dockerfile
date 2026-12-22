FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir "numpy<2" pandas==2.2.3

# Connecteurs Kafka et Elasticsearch intégrés à l'image : aucun téléchargement au démarrage.
ARG MVN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MVN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/elasticsearch/elasticsearch-spark-30_2.12/8.17.4/elasticsearch-spark-30_2.12-8.17.4.jar /opt/spark/jars/

WORKDIR /app
COPY *.py log4j2.properties ./
RUN mkdir -p /checkpoints /models && chown -R spark:spark /checkpoints /models /app
USER spark
ENV PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 LANG=C.UTF-8
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", \
     "--conf", "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/app/log4j2.properties -Dfile.encoding=UTF-8", \
     "--conf", "spark.sql.shuffle.partitions=4", "stream.py"]
