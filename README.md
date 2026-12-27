# MarketPulse Live

My City Pulse bonus project (Programming for AI). Instead of weather I used market data: news, crypto and gold prices, and inflation.

Every minute a cron job collects data from 3 APIs and a CSV inbox folder. The raw files are saved in a staging volume and one message per file goes to RabbitMQ. 4 workers clean the data and save it in PostgreSQL. After each batch a worker sends an event through Redis, and the API pushes it to the dashboard over a WebSocket. Prometheus and Grafana show the health of the pipeline.

```
ingestor (cron) -> staging volume -> RabbitMQ "batches.raw" -> worker x4 -> PostgreSQL
                                          |                        |
                                   "batches.dead"            Redis pub/sub -> api (WebSocket) -> dashboard
workers /metrics + rabbitmq + pushgateway -> Prometheus -> Grafana
```

## Data sources

| Source | What | Key |
|---|---|---|
| Finnhub `/api/v1/news` | market news (general + crypto) | free key in `.env` |
| CoinGecko `/simple/price` | Bitcoin, Ethereum, Solana, Gold (PAX Gold token = 1 ounce) | no key |
| World Bank `FP.CPI.TOTL.ZG` | yearly inflation for Pakistan, USA, World | no key |
| `inbox/*.csv` | my own headlines (published_at, headline, summary, publisher, url) | - |

## How to run

You need Docker Desktop and a free key from https://finnhub.io/register

```bash
docker --version              # check docker is installed
cp .env.example .env          # windows powershell: copy .env.example .env   -> then put your key in .env
docker compose up -d --build  # builds my 3 images, pulls the rest, starts all 13 containers
docker compose ps             # after ~30 s every container with a health check says (healthy)
```

| Open | What you see |
|---|---|
| http://localhost:8081 | live dashboard |
| http://localhost:8000/metrics | the api's numbers for Prometheus |
| http://localhost:8000/api/summary | the api's data as JSON |
| http://localhost:15672 | RabbitMQ (guest / guest) |
| http://localhost:9090 | Prometheus (Status -> Target health: everything UP) |
| http://localhost:3000 | Grafana (admin / admin), opens on the pipeline health dashboard |

If the key is missing only news fails, prices and inflation still work.

## Docker files in this project

- **3 Dockerfiles I wrote** (`ingestor/`, `worker/`, `api/`): `FROM python:3.12`, `WORKDIR /app`, `COPY` + `RUN pip install`, `EXPOSE 8000`, `HEALTHCHECK`, `CMD`.
- **Ready-made images from Docker Hub**: `rabbitmq:4.4-management`, `postgres:16-alpine`, `redis:7-alpine`, `nginx:1.27-alpine`, `prom/pushgateway`, `prom/prometheus:v3.5.0`, `grafana/grafana:12.1.0`.
- **`compose.yaml`** starts all of them on one network, so they find each other by service name (`rabbitmq`, `postgres` ...). `depends_on` + `condition: service_healthy` makes the workers wait until RabbitMQ and PostgreSQL are really ready.
- **Health**: `HEALTHCHECK` tells Docker if a container answers. Prometheus + Grafana show how it is doing over time.

## Cheat sheet

| Command | What it does |
|---|---|
| `docker compose up -d --build` | build and start everything |
| `docker compose ps` | list the containers and their health |
| `docker compose logs worker` | read the workers' output |
| `docker compose stop worker` / `start worker` | stop / start the 4 workers |
| `docker exec rabbitmq rabbitmqctl list_queues` | how many messages wait in each queue |
| `docker images` | list images |
| `docker compose down` | remove all containers (files and database stay) |
| `docker compose down -v` | same, and delete the database too |

## PromQL to try (Prometheus -> Query)

```
up
batches_processed_total
process_resident_memory_bytes
rate(process_cpu_seconds_total[1m])
time() - process_start_time_seconds
rabbitmq_queue_messages
rabbitmq_queue_consumers
sum(rabbitmq_global_messages_received_total)
```

Alerts (in `monitoring/alert_rules.yml`): **WorkerDown** (fewer than 4 workers), **ApiDown**, **QueueBacklog** (more than 20 waiting for 2 min), **DeadLetterGrowing**.

## Folders

| Folder | What it does |
|---|---|
| `ingestor/` | cron job: calls the APIs, reads the inbox, saves raw files, sends queue messages |
| `worker/` | `worker.py` takes messages and saves rows, `cleaning.py` has the cleaning rules, `crash.py` is for the crash demo |
| `api/` | FastAPI: REST endpoints and the `/ws` WebSocket |
| `dashboard/` | html/css/js page served by nginx |
| `db/init.sql` | tables: batches, news, prices, inflation |
| `monitoring/` | prometheus config, alert rules, grafana datasource + dashboard |
| `sample_data/` | `sample_news.csv` (40 demo headlines) and `messy_news.csv` (rows with mistakes to test cleaning) |
| `proposal/` | project proposal |

## Cleaning (in the worker)

- check every row with Pydantic (headline at least 10 chars, url starts with http, price > 0, date is valid)
- clean text (`&amp;` -> `&`, extra spaces)
- convert units: unix time -> date, gold price per ounce -> per tola
- remove duplicates (same id or same headline)
- new fields: `topic` (economy / gold / inflation / crypto / tech, other news is dropped) and `move_level` (calm < 2%, moving < 5%, big move >= 5%)

## Demo commands

```bash
# 1. scaling
docker compose up -d --scale worker=1
docker compose exec ingestor python ingest.py --burst 30
docker compose up -d --scale worker=4

# 2. fault tolerance (crash a worker while a burst is running)
docker compose exec ingestor python ingest.py --burst 10
docker compose exec --index 2 worker python crash.py
docker compose ps worker            # worker-2 comes back by itself

# 3. idempotency (same batch twice -> same count)
docker compose exec postgres psql -U marketpulse -c "select count(*) from news"
docker compose exec ingestor python ingest.py --replay <batch_id>

# 4. dead-letter queue
docker compose exec ingestor python ingest.py --bad

# 5. decoupling (queue keeps the batches while workers are stopped)
docker compose stop worker
docker compose exec ingestor python ingest.py --burst 5
docker compose start worker

# 6. csv inbox + cleaning
cp sample_data/messy_news.csv inbox/        # windows: copy sample_data\messy_news.csv inbox\
docker compose logs worker | grep messy     # "2 rows, 5 rejected"
```

## Troubleshooting

- **Port already in use**: another program uses 3000, 8000, 8081, 9090 or 15672. Stop it, or change the left number in `compose.yaml` (`"3001:3000"`).
- **A container says unhealthy**: `docker compose logs <name>` shows why.
- **`entrypoint.sh` not found on Windows**: the Dockerfile already fixes Windows line endings, so run `docker compose up -d --build` again.
- **Grafana asks for a new password**: press Skip.

On the dashboard, **Pause stream** stops updating the page and **Drop the connection** closes the WebSocket (it reconnects after 2 seconds).

Prices and news are only for learning, not financial advice.
