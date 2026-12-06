"""Divvy station_status as a stream: producer.py publishes the GBFS feed to Kafka and the Spark Declarative Pipeline
of this folder (spark-pipeline.yml) reads the topic into Delta tables."""
import os

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'kafka:9092')
TOPIC = 'divvy.station_status'
