# Worker - 4 copies of this run at the same time.
#
# For every message from the queue "batches.raw":
#   1. read the raw file from staging
#   2. clean it (cleaning.py)
#   3. save rows in postgres (upsert, so running twice is safe)
#   4. ack the message ONLY after the save worked
#   5. send a small event to redis so the dashboard updates
#
# If something fails we put the message back (max 3 tries).
# After 3 tries it goes to "batches.dead".
# If the worker crashes before the ack, rabbitmq gives the message to another worker.

import json
import os
import socket
import time
from datetime import datetime, timezone

import pika
import psycopg2
import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from psycopg2.extras import execute_values

from cleaning import clean_batch

MAX_TRIES = 3
WORKER_NAME = socket.gethostname()  # container id, different for each worker
DELAY = float(os.getenv("WORK_DELAY_SECONDS", "0"))  # only to make the scaling demo easier to see

# metrics for prometheus (names from the slides)
batches_processed = Counter("batches_processed_total", "batches done")
batches_failed = Counter("batches_failed_total", "batch tries that failed")
rows_written = Counter("rows_written_total", "rows saved in postgres")
processing_time = Histogram("batch_processing_seconds", "time for one batch",
                            buckets=(0.5, 1, 2, 3, 5, 10, 30))
worker_busy = Gauge("worker_busy", "1 when working, 0 when waiting")


def get_db():
    while True:
        try:
            return psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "postgres"),
                dbname=os.getenv("POSTGRES_DB", "marketpulse"),
                user=os.getenv("POSTGRES_USER", "marketpulse"),
                password=os.getenv("POSTGRES_PASSWORD", "marketpulse"),
            )
        except psycopg2.OperationalError:
            print("postgres not ready, waiting...")
            time.sleep(3)


db = get_db()
r = redis.Redis(host="redis", port=6379)

# ON CONFLICT ... DO UPDATE = if the row is already there, update it instead of adding a copy
SQL = {
    "news": """
        INSERT INTO news (source, article_id, headline, summary, publisher, url, topic, published_at, batch_id)
        VALUES %s
        ON CONFLICT (source, article_id) DO UPDATE SET
            headline = EXCLUDED.headline, summary = EXCLUDED.summary, topic = EXCLUDED.topic,
            batch_id = EXCLUDED.batch_id, updated_at = now()
    """,
    "prices": """
        INSERT INTO prices (asset, price_usd, change_24h, move_level, price_time, batch_id)
        VALUES %s
        ON CONFLICT (asset, price_time) DO UPDATE SET
            price_usd = EXCLUDED.price_usd, change_24h = EXCLUDED.change_24h,
            move_level = EXCLUDED.move_level, batch_id = EXCLUDED.batch_id
    """,
    "inflation": """
        INSERT INTO inflation (country, year, inflation_pct, batch_id)
        VALUES %s
        ON CONFLICT (country, year) DO UPDATE SET
            inflation_pct = EXCLUDED.inflation_pct, batch_id = EXCLUDED.batch_id, updated_at = now()
    """,
}

COLUMNS = {
    "news": ["source", "article_id", "headline", "summary", "publisher", "url", "topic", "published_at", "batch_id"],
    "prices": ["asset", "price_usd", "change_24h", "move_level", "price_time", "batch_id"],
    "inflation": ["country", "year", "inflation_pct", "batch_id"],
}


def set_status(batch_id, status, error=None):
    cur = db.cursor()
    cur.execute("UPDATE batches SET status = %s, error = %s, updated_at = now() WHERE batch_id = %s",
                (status, error, batch_id))
    if status == "processing":
        cur.execute("UPDATE batches SET attempts = attempts + 1 WHERE batch_id = %s", (batch_id,))
    db.commit()


def save_rows(table, source, batch_id, rows):
    values = []
    for row in rows:
        row["source"] = source
        row["batch_id"] = batch_id
        values.append(tuple(row.get(col) for col in COLUMNS[table]))

    cur = db.cursor()
    if values:
        execute_values(cur, SQL[table], values)
    cur.execute("UPDATE batches SET status = 'done', error = NULL, rows_written = %s, updated_at = now() "
                "WHERE batch_id = %s", (len(values), batch_id))
    db.commit()  # rows and batch status saved together


def send_event(event):
    try:
        r.publish("marketpulse.events", json.dumps(event))
    except Exception as e:
        print("redis error:", e)  # dashboard misses one update, data is still saved


def on_message(channel, method, properties, body):
    global db
    msg = json.loads(body)
    batch_id = msg["batch_id"]
    source = msg["source"]
    tries = (properties.headers or {}).get("attempts", 0) + 1
    print(WORKER_NAME, "got", batch_id, "try", tries)

    if db.closed:  # postgres restarted, connect again
        db = get_db()

    worker_busy.set(1)
    start = time.time()
    try:
        set_status(batch_id, "processing")
        time.sleep(DELAY)

        table, rows, rejected = clean_batch(source, msg["file_path"])
        save_rows(table, source, batch_id, rows)

        # ack only after the database commit
        channel.basic_ack(delivery_tag=method.delivery_tag)

        batches_processed.inc()
        rows_written.inc(len(rows))
        processing_time.observe(time.time() - start)
        print(WORKER_NAME, batch_id, "done:", len(rows), "rows,", rejected, "rejected")

        # prices that moved 5% or more in 24h -> alert on dashboard
        big_moves = []
        if table == "prices":
            for row in rows:
                if row["move_level"] == "big move" and row["asset"] != "Gold (1 tola)":
                    big_moves.append({"asset": row["asset"], "change_24h": row["change_24h"]})

        send_event({"type": "batch_done", "batch_id": batch_id, "source": source,
                    "rows": len(rows), "rejected": rejected, "worker": WORKER_NAME,
                    "big_moves": big_moves, "time": datetime.now(timezone.utc).isoformat()})

    except Exception as e:
        print(WORKER_NAME, batch_id, "FAILED:", e)
        batches_failed.inc()
        try:
            db.rollback()  # undo half saved rows
        except Exception:
            db = get_db()

        error = str(e)[:300]
        if tries < MAX_TRIES:
            # put it back in the queue and try again
            queue = "batches.raw"
            set_status(batch_id, "pending", error)
        else:
            # failed 3 times -> dead-letter queue
            queue = "batches.dead"
            set_status(batch_id, "failed", error)
            send_event({"type": "batch_failed", "batch_id": batch_id, "error": error[:150],
                        "worker": WORKER_NAME, "time": datetime.now(timezone.utc).isoformat()})

        channel.basic_publish(exchange="", routing_key=queue, body=body,
                              properties=pika.BasicProperties(delivery_mode=2, headers={"attempts": tries}))
        channel.basic_ack(delivery_tag=method.delivery_tag)  # remove the old copy
    finally:
        worker_busy.set(0)


def main():
    start_http_server(8000)  # prometheus reads http://worker:8000/metrics

    while True:
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq", heartbeat=60))
            break
        except pika.exceptions.AMQPConnectionError:
            print("rabbitmq not ready, waiting...")
            time.sleep(3)

    channel = conn.channel()
    channel.queue_declare(queue="batches.raw", durable=True)
    channel.queue_declare(queue="batches.dead", durable=True)
    channel.basic_qos(prefetch_count=1)  # take only 1 message at a time
    channel.basic_consume(queue="batches.raw", on_message_callback=on_message, auto_ack=False)
    print(WORKER_NAME, "waiting for batches...")
    channel.start_consuming()


if __name__ == "__main__":
    main()
