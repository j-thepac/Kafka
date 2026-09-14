from kafka import KafkaProducer
import os
import json
from pathlib import Path
from datetime import datetime

kp=KafkaProducer(
    bootstrap_servers=os.environ["AIVEN_KAFKA_BOOTSTRAP"],
    security_protocol="SASL_SSL",
    sasl_mechanism="PLAIN",
    sasl_plain_username=os.environ["AIVEN_KAFKA_USN"],
    sasl_plain_password=os.environ["AIVEN_KAFKA_PASS"],
    ssl_cafile=Path(__file__).resolve().parent / "ca.pem",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

kp.send("veg_prices", key="partition1", value={"name": "tomato", "price": 10, "ts": "2026-09-14T01:00:00"}) 

kp.flush()
kp.close()


