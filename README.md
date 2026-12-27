# Mohaymen Data Engineering Project

A two-part data engineering project:

1. **Part 1 — Cities API**: A FastAPI service backed by PostgreSQL, a Redis LRU cache (max 10 entries, 10-minute TTL), and Kafka request logging (`http-request-logs` topic).
2. **Part 2 — REF SMS Analytics**: A PySpark Structured Streaming job that reads SMS CDR CSV data and a pay-type reference workbook (`Ref.xlsx`), then writes 4 analytical CSV reports to MinIO (S3-compatible object storage).

## Project Structure

```text
.
├── alembic/                  # Database migrations
├── data/
│   ├── Cities/
│   │   └── CountryCode-City.csv
│   └── REF_SMS/
│       ├── REF_CBS_SMS2.csv
│       └── Ref.xlsx
├── spark_job/
│   ├── main.py               # Spark Structured Streaming job
│   └── requirements.txt      # Python dependencies for Spark container
├── src/
│   ├── config.py             # Environment configuration loader
│   ├── main.py               # FastAPI entrypoint (src.main:app)
│   ├── entity/               # Domain models
│   ├── messaging/            # Kafka request log publisher
│   ├── presentation/http/    # Routes, schemas, middleware, DI
│   ├── repositories/         # PostgreSQL and Redis implementations
│   └── services/             # Business logic (CityService)
├── .env.example              # Environment variable template
├── alembic.ini
├── compose.yaml              # PostgreSQL, Redis, Kafka, MinIO, Spark
├── import_cities.py          # Bulk CSV loader via PUT /cities
└── requirements.txt          # Python dependencies for the API
```

## Prerequisites

- **Docker** and **Docker Compose** (v2)
- **Python 3.10+** (local API virtualenv)

## 1. Configure Environment Variables

Copy the example environment file and adjust values if needed:

```bash
cp .env.example .env
```

Default variables in `.env.example`:

| Variable | Default | Used By | Notes |
| --- | --- | --- | --- |
| `POSTGRES_HOST` | `localhost` | API / Alembic | Optional (defaults to `localhost`) |
| `POSTGRES_PORT` | `55432` | Docker / API / Alembic | Optional (must be `1..65535`) |
| `POSTGRES_DB` | `mohaymen` | Docker / API / Alembic | Required |
| `POSTGRES_USER` | `mohaymen` | Docker / API / Alembic | Required |
| `POSTGRES_PASSWORD` | `mohaymen_dev` | Docker / API / Alembic | Required |
| `REDIS_URL` | `redis://localhost:6381/0` | API | Required |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | API | Required |
| `MINIO_ROOT_USER` | `mohaymen` | Docker (MinIO, Spark) | Defaulted in `compose.yaml` |
| `MINIO_ROOT_PASSWORD` | `mohaymen_minio_dev` | Docker (MinIO, Spark) | Defaulted in `compose.yaml` |

## 2. Start Infrastructure with Docker Compose

Start PostgreSQL, Redis, Kafka, and MinIO in the background:

```bash
docker compose up -d
```

Check that services are running and healthy:

```bash
docker compose ps
```

Exposed local ports:

| Service | Host Port | Description |
| --- | --- | --- |
| PostgreSQL | `127.0.0.1:55432` | Configurable via `POSTGRES_PORT` |
| Redis | `127.0.0.1:6381` | AOF persistence enabled |
| Kafka | `127.0.0.1:9092` | Single-node KRaft broker/controller |
| MinIO API | `127.0.0.1:9000` | S3-compatible endpoint |
| MinIO Console | `127.0.0.1:9001` | Web UI (login with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`) |

Wait until `postgres`, `redis`, and `kafka` report `healthy` before running migrations or starting the API.

## 3. Set Up the Python Environment

Create and activate a virtual environment, then install dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## 4. Run Database Migrations

Apply Alembic migrations to create the `cities` table and unique constraint on `city`:

```bash
alembic upgrade head
```

## 5. Run the FastAPI Server (Uvicorn)

Start the API server:

```bash
uvicorn src.main:app --host 127.0.0.1 --port 8000 --reload
```

For production-style runs (without auto-reload), omit `--reload`.

On startup, the application lifespan automatically:
- Ensures the Kafka topic `http-request-logs` exists (1 partition, replication factor 1).
- Starts the async Kafka producer.
- Connects to Redis for LRU caching.

Interactive API documentation is available at:
- Swagger UI: `http://127.0.0.1:8000/docs`
- ReDoc: `http://127.0.0.1:8000/redoc`

## 6. Import Cities Data

With the Uvicorn server running on `http://127.0.0.1:8000`, run the import script in a separate terminal (with the virtualenv activated):

```bash
python import_cities.py
```

This reads `data/Cities/CountryCode-City.csv` (`countyCode`, `city`) and sends each row to `PUT /cities`. Rows with empty fields or HTTP errors are logged to `stderr` and counted as failed.

> Note: `import_cities.py` uses the hardcoded URL `http://127.0.0.1:8000`. Keep Uvicorn bound to port `8000` when running it.

## 7. API Usage

### Upsert a city

`PUT /cities` inserts a new city or updates `countyCode` if the city already exists, then invalidates its Redis cache entry.

```bash
curl -X PUT http://127.0.0.1:8000/cities \
  -H "Content-Type: application/json" \
  -d '{"city": "Tehran", "countyCode": "IR"}'
```

Response (`200 OK`):

```json
{
  "id": 1,
  "city": "Tehran",
  "countyCode": "IR",
  "create_at": "2026-12-27T12:00:00Z",
  "update_at": "2026-12-27T12:00:00Z"
}
```

### Get a city's county code

`GET /cities/{city}/county-code` checks Redis first (atomic LRU touch via Lua script), falls back to PostgreSQL on cache miss or Redis error, and caches the result for 10 minutes (up to 10 most recently used cities).

```bash
curl http://127.0.0.1:8000/cities/Tehran/county-code
```

Response (`200 OK`):

```json
{
  "countyCode": "IR"
}
```

Returns `404 Not Found` with `{"detail": "City not found"}` if the city does not exist.

## 8. Inspect Kafka Logs and Redis Cache

### Kafka request logs

Every HTTP request publishes a JSON log event to the `http-request-logs` topic with:
- `method`, `path`, `status_code`, `duration_ms`
- `cache_status` (`hit`, `miss`, `unavailable`, or `not_applicable`)
- `cache_hit_percentage` (cumulative percentage since API process startup, or `null` before the first cache lookup)

Consume messages from the topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic http-request-logs \
  --from-beginning
```

### Redis LRU cache

Inspect the current LRU list (most recent first):

```bash
docker compose exec redis redis-cli LRANGE mohaymen:city:county_code:lru 0 -1
```

## 9. Run Part 2: Spark Streaming Job & MinIO

The `spark-job` service uses the `part2` Compose profile and `apache/spark:3.5.7` (Hadoop `3.3.4`, Python `3.8.10`).

### 9.1 Ensure the MinIO bucket exists

Open the MinIO Console at `http://127.0.0.1:9001`, sign in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`, and create a bucket named `reports`.

### 9.2 Install Spark Python dependencies (one-time)

Install `spark_job/requirements.txt` (`pandas==2.0.3`, `numpy<1.25`, `openpyxl==3.1.5`) into the `spark_pydeps` volume mounted at `/opt/pydeps`:

```bash
docker compose --profile part2 run --rm --entrypoint sh spark-job -c \
  "pip3 install --no-cache-dir --target /opt/pydeps -r /workspace/spark_job/requirements.txt"
```

### 9.3 Submit the Spark job

Run the Structured Streaming job (uses `trigger(availableNow=True)` and reads CSVs from `data/REF_SMS/*.csv` alongside `data/REF_SMS/Ref.xlsx`):

```bash
docker compose --profile part2 run --rm spark-job \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /workspace/spark_job/main.py
```

### 9.4 Output reports in MinIO

Amounts in `DEBIT_AMOUNT_42` are divided by `10000` to convert milli-rials to tomans (negative values are kept for net revenue). Outputs are written as single-file CSV directories under `s3a://reports/`:

| Path | Description |
| --- | --- |
| `report_1_daily_revenue` | Daily total revenue in tomans |
| `report_2_15m_revenue` | 15-minute revenue per raw `PAYTYPE_515` code |
| `report_3_15m_min_max` | Min and max 15-minute revenue and timestamp per pay-type code |
| `report_4_15m_count_revenue_named` | 15-minute record count and revenue per pay-type label (joined with `Ref.xlsx`) |

Checkpoints are stored at `s3a://reports/_checkpoints/ref_sms_reports`.

> Note: `write_reports` uses `mode("overwrite")` per `foreachBatch` micro-batch, so subsequent incremental batches overwrite previous report files rather than merging across batches.

## 10. Stop Services

Stop containers while keeping data volumes:

```bash
docker compose down
```

Stop containers and remove all persistent volumes (PostgreSQL, Redis, Kafka, MinIO, `spark_pydeps`):

```bash
docker compose --profile part2 down -v
```
