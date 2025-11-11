from confluent_kafka import Consumer
import os, json, datetime as dt, pathlib

ROOT = os.getenv("RAW_ROOT", "/opt/airflow/data/raw") 
TOPIC = "engagement-events"

os.makedirs(ROOT, exist_ok=True)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:19092")


c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "broker.address.family": "v4",
    "group.id": "lander",
    "auto.offset.reset": "earliest",
})
c.subscribe([TOPIC])

def raw_path(now):
    return f"{ROOT}/year={now:%Y}/month={now:%m}/day={now:%d}/events-{now:%H%M%S}.jsonl"

def flush(buf):
    if not buf: return
    now = dt.datetime.now(dt.timezone.utc)
    path = raw_path(now)
    pathlib.Path(os.path.dirname(path)).mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for rec in buf:
            f.write(json.dumps(rec) + "\n")
    print("wrote", path)

batch, max_batch, size, max_bytes = [], 500, 0, 5_000_000
try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            flush(batch); batch, size = [], 0
            break
        if msg.error(): 
            continue
        val = json.loads(msg.value())
        batch.append(val)
        size += len(msg.value())
        if len(batch) >= max_batch or size >= max_bytes:
            flush(batch); batch, size = [], 0
finally:
    c.close()
