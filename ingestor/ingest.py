# Ingestor - cron runs this file every minute.
# It only COLLECTS data. It does not clean anything (cleaning is done by the workers).
#
# Steps:
#   1. call 3 APIs (Finnhub news, CoinGecko prices, World Bank inflation)
#   2. pick up new CSV files from the inbox folder
#   3. save each raw response in /staging/raw/<date>/ without changing it
#   4. add a row in the batches table (status = pending)
#   5. send one message per batch to RabbitMQ
#
# Extra commands for the demo:
#   python ingest.py --burst 30      -> make 30 small batches from the sample csv
#   python ingest.py --bad           -> send a broken file (ends in dead-letter queue)
#   python ingest.py --replay ID     -> send an old batch again

import argparse
import csv
import io
import json
import os
import shutil
import time
from datetime import datetime, timezone

import pika
import psycopg2
import requests
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

STAGING_DIR = "/staging/raw"
INBOX_DIR = "/inbox"
SAMPLE_CSV = "/sample_data/sample_news.csv"

# api key comes from the .env file, not written in code
FINNHUB_KEY = os.getenv("FINNHUB_API_KEY", "")


def get_db():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.getenv("POSTGRES_DB", "marketpulse"),
        user=os.getenv("POSTGRES_USER", "marketpulse"),
        password=os.getenv("POSTGRES_PASSWORD", "marketpulse"),
    )


def get_queue():
    # rabbitmq can be slow to start, so try a few times
    for i in range(20):
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host="rabbitmq"))
            break
        except pika.exceptions.AMQPConnectionError:
            print("rabbitmq not ready, waiting...")
            time.sleep(3)
    else:
        raise SystemExit("could not connect to rabbitmq")

    channel = conn.channel()
    channel.queue_declare(queue="batches.raw", durable=True)
    channel.queue_declare(queue="batches.dead", durable=True)
    return conn, channel


def save_raw(batch_id, ext, data):
    # save bytes exactly as we got them
    folder = os.path.join(STAGING_DIR, datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, batch_id + "." + ext)
    with open(path, "wb") as f:
        f.write(data)
    return path


def send_batch(db, channel, batch_id, source, path):
    # 1) note the batch in the database
    cur = db.cursor()
    cur.execute(
        "INSERT INTO batches (batch_id, source, file_path) VALUES (%s, %s, %s) "
        "ON CONFLICT (batch_id) DO NOTHING",
        (batch_id, source, path),
    )
    db.commit()

    # 2) send one message to the queue
    msg = {"batch_id": batch_id, "source": source, "file_path": path}
    channel.basic_publish(
        exchange="",
        routing_key="batches.raw",
        body=json.dumps(msg),
        properties=pika.BasicProperties(delivery_mode=2, headers={"attempts": 0}),  # 2 = saved on disk
    )
    print("sent", batch_id)


# ---------- the 3 APIs ----------

def get_news(category):
    # category is "general" or "crypto". each one is its own call and its own raw file
    if not FINNHUB_KEY or FINNHUB_KEY == "paste-your-key-here":
        raise ValueError("no FINNHUB_API_KEY in .env")
    r = requests.get("https://finnhub.io/api/v1/news",
                     params={"category": category, "token": FINNHUB_KEY}, timeout=30)
    r.raise_for_status()
    return r.content


def get_prices():
    # pax-gold token = 1 ounce of gold, so we use it as the gold price
    r = requests.get("https://api.coingecko.com/api/v3/simple/price",
                     params={"ids": "bitcoin,ethereum,solana,pax-gold",
                             "vs_currencies": "usd",
                             "include_24hr_change": "true",
                             "include_last_updated_at": "true"},
                     timeout=30)
    r.raise_for_status()
    return r.content


def get_inflation():
    # FP.CPI.TOTL.ZG = yearly inflation %, for Pakistan, USA and World
    r = requests.get("https://api.worldbank.org/v2/country/PAK;USA;WLD/indicator/FP.CPI.TOTL.ZG",
                     params={"format": "json", "mrv": 5}, timeout=30)
    r.raise_for_status()
    return r.content


def check_inbox(db, channel, stamp):
    count = 0
    if not os.path.isdir(INBOX_DIR):
        return 0
    for name in sorted(os.listdir(INBOX_DIR)):
        if not name.endswith(".csv"):
            continue
        full_path = os.path.join(INBOX_DIR, name)
        batch_id = "csv_" + stamp + "_" + name[:-4].replace(" ", "_")
        with open(full_path, "rb") as f:
            path = save_raw(batch_id, "csv", f.read())
        # move it so we don't read the same file again next minute
        os.makedirs(os.path.join(INBOX_DIR, "collected"), exist_ok=True)
        shutil.move(full_path, os.path.join(INBOX_DIR, "collected", stamp + "_" + name))
        send_batch(db, channel, batch_id, "csv", path)
        count += 1
    return count


def push_metrics(sent, errors):
    # ingestor stops after a few seconds so prometheus can't scrape it.
    # we push the numbers to the pushgateway instead
    reg = CollectorRegistry()
    Gauge("ingestor_batches_published", "batches sent in last run", registry=reg).set(sent)
    Gauge("ingestor_source_errors", "sources that failed in last run", registry=reg).set(errors)
    Gauge("ingestor_last_run_timestamp", "time of last run", registry=reg).set_to_current_time()
    try:
        push_to_gateway("pushgateway:9091", job="ingestor", registry=reg)
    except Exception as e:
        print("pushgateway error:", e)


def normal_run():
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    print("ingestor run", stamp)
    db = get_db()
    conn, channel = get_queue()
    sent = 0
    errors = 0

    # (name for the batch id, source type for the worker, function that calls the api)
    sources = [
        ("news_general", "news", lambda: get_news("general")),
        ("news_crypto", "news", lambda: get_news("crypto")),
        ("prices", "prices", get_prices),
        ("inflation", "inflation", get_inflation),
    ]
    for name, source, func in sources:
        # if one api is down the others should still work
        try:
            data = func()
            batch_id = name + "_" + stamp
            path = save_raw(batch_id, "json", data)
            send_batch(db, channel, batch_id, source, path)
            sent += 1
        except Exception as e:
            errors += 1
            msg = str(e)
            if FINNHUB_KEY:
                msg = msg.replace(FINNHUB_KEY, "***")  # never show the key in logs
            print(name, "failed:", msg)

    sent += check_inbox(db, channel, stamp)
    conn.close()
    db.close()
    push_metrics(sent, errors)
    print("done:", sent, "batches sent,", errors, "errors")


# ---------- demo commands ----------

def burst(n):
    # split sample csv into n small files to fill up the queue
    with open(SAMPLE_CSV, encoding="utf-8-sig") as f:
        rows = list(csv.reader(f))
    header = rows[0]
    data = rows[1:]
    size = max(1, len(data) // n)

    db = get_db()
    conn, channel = get_queue()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    for i in range(n):
        part = data[i * size:(i + 1) * size]
        if i == n - 1:
            part = data[i * size:]  # last one takes what is left
        if not part:
            part = data[:size]
        text = io.StringIO()
        writer = csv.writer(text)
        writer.writerow(header)
        writer.writerows(part)
        batch_id = "csv_" + stamp + "_burst" + str(i + 1)
        path = save_raw(batch_id, "csv", text.getvalue().encode())
        send_batch(db, channel, batch_id, "csv", path)
    conn.close()
    db.close()


def bad_batch():
    # broken json -> worker fails 3 times -> dead-letter queue
    db = get_db()
    conn, channel = get_queue()
    batch_id = "prices_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S") + "_BAD"
    path = save_raw(batch_id, "json", b'{"bitcoin": {"usd": 9, BROKEN')
    send_batch(db, channel, batch_id, "prices", path)
    conn.close()
    db.close()


def replay(batch_id):
    # send an old batch again. row count in db should stay the same
    db = get_db()
    cur = db.cursor()
    cur.execute("SELECT source, file_path FROM batches WHERE batch_id = %s", (batch_id,))
    row = cur.fetchone()
    if row is None:
        raise SystemExit("batch not found: " + batch_id)
    conn, channel = get_queue()
    send_batch(db, channel, batch_id, row[0], row[1])
    conn.close()
    db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--burst", type=int)
    parser.add_argument("--bad", action="store_true")
    parser.add_argument("--replay")
    args = parser.parse_args()

    if args.burst:
        burst(args.burst)
    elif args.bad:
        bad_batch()
    elif args.replay:
        replay(args.replay)
    else:
        normal_run()
