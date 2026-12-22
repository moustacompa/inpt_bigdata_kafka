FROM python:3.12-slim
RUN pip install --no-cache-dir kafka-python==2.0.6
WORKDIR /app
COPY producer.py .
ENTRYPOINT ["python", "-u", "producer.py"]
