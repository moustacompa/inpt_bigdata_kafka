#!/bin/bash
# Conteneur 1 du cluster : le master Spark, et le driver qui lui soumet l'application.
set -e
MASTER=spark://spark-master:7077
/opt/spark/bin/spark-class org.apache.spark.deploy.master.Master --host spark-master --port 7077 --webui-port 8080 &
until (exec 3<>/dev/tcp/spark-master/7077) 2>/dev/null; do sleep 1; done

# Les modules Python sont envoyés aux exécuteurs avec --py-files.
exec /opt/spark/bin/spark-submit --master "$MASTER" --deploy-mode client \
  --driver-memory 1g --executor-memory "${EXECUTOR_MEMORY:-1200m}" \
  --py-files classification.py,extraction.py,train.py \
  --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.extraJavaOptions="-Dlog4j2.configurationFile=file:/app/log4j2.properties -Dfile.encoding=UTF-8" \
  --conf spark.executor.extraJavaOptions="-Dlog4j2.configurationFile=file:/app/log4j2.properties -Dfile.encoding=UTF-8" \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.scheduler.mode=FAIR \
  "${1:-stream.py}"
