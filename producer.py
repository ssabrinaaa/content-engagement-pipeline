from confluent_kafka import Producer
import json, uuid, random, datetime as dt
import os
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:19092")


p = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "broker.address.family": "v4"   # avoid ::1
})
topic = "engagement-events"
actions = ["view","like","comment","share","save"]

def make_event():
    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": dt.datetime.now(dt.timezone.utc).isoformat(),
        "user_id": f"u_{random.randint(1,100)}",
        "content_id": f"c_{random.randint(1,30)}",
        "action": random.choice(actions),
    }

for i in range(10):
    ev = make_event()
    p.produce(topic, key=ev["user_id"], value=json.dumps(ev))
p.flush()
print("Produced 10 events.")
