"""Niveau 1 : lit un fichier texte ligne par ligne et envoie chaque ligne dans Kafka."""
import os
import sys
import time

from kafka import KafkaProducer

path = sys.argv[1] if len(sys.argv) > 1 else "/data/offres.txt"
topic = os.environ["KAFKA_TOPIC"]
delay = float(os.environ.get("DELAY_SECONDS", "1"))

producer = KafkaProducer(
    bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"],
    value_serializer=lambda line: line.encode("utf-8"),
    acks="all",
)

sent = 0
with open(path, encoding="utf-8") as lines:
    for line in lines:
        line = line.strip()
        if not line:
            continue
        # .get() attend l'accusé de réception : une erreur Kafka arrête le script.
        meta = producer.send(topic, line).get(timeout=30)
        sent += 1
        print(f"[partition {meta.partition}, offset {meta.offset}] {line[:90]}")
        time.sleep(delay)
producer.close()
print(f"{sent} lignes envoyées dans le topic « {topic} ».")
