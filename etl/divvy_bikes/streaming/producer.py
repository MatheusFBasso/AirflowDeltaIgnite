"""Publishes the Divvy station_status feed to Kafka: one message per station, keyed by station_id.
Reads the feed every ttl seconds (60) and skips a snapshot already sent. Runs in the divvy-producer container."""
import json
import time

from confluent_kafka import Producer

from common.extract import get_json
from common.utils import log
from divvy_bikes.apis.divvy_bikes import FEEDS, GBFS
from divvy_bikes.streaming import KAFKA_BOOTSTRAP, TOPIC


def messages(feed: dict):
    """(station_id, JSON) for each station; the JSON also carries the feed's last_updated."""
    for station in feed['data']['stations']:
        yield station['station_id'], json.dumps({**station, 'last_updated': feed['last_updated']})


def main() -> None:
    producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP})
    sent = None
    while True:
        feed = get_json(f"{GBFS}/{FEEDS['station_status']}.json")
        if feed['last_updated'] != sent:
            for key, value in messages(feed):
                producer.produce(TOPIC, key=key, value=value)
            if producer.flush(30):
                raise RuntimeError(f'Kafka did not receive every message of {TOPIC}')
            sent = feed['last_updated']
            log(f"DIVVY | station_status {sent} -> {TOPIC} ({len(feed['data']['stations'])} stations)")
        time.sleep(feed.get('ttl') or 60)


if __name__ == '__main__':
    main()
