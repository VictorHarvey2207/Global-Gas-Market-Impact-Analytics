import json
from datetime import datetime, timezone

from kafka import KafkaProducer

from messify import messify, shuffle_buffer

# acks all and retries so a message is not lost if a broker dies (needs more than one broker to matter)
producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all", retries=5,
                         value_serializer=lambda record: json.dumps(record).encode("utf-8"))

# the records wait here until send_all is called
buffer = []


def publish(source, indicator, date, value, series_id=None, unit=None, description=None):
    # every field is sent as text, cleaning is done later in spark
    record = {
        "source": source,
        "indicator": indicator,
        "series_id": series_id,
        "date": None if date is None else str(date),
        "value": None if value is None else str(value),
        "ingested_at": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
        "unit": unit,
        "description": description,
    }

    # add the mess on purpose
    buffer.extend(messify(record))


def send_all():
    global buffer

    # shuffle, then send everything to kafka
    records = shuffle_buffer(buffer)
    buffer = []
    for record in records:
        producer.send("market-data", value=record)
    producer.flush()
    print("sent", len(records), "messages to kafka (with the repeats)")
