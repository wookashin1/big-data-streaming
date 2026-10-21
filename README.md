# Air Quality Data Pipeline with Kafka and Spark Structured Streaming

A university Big Data project. It collects air-quality measurements from the
[OpenAQ v3 API](https://docs.openaq.org/), moves them through Apache Kafka, and
aggregates them with Spark Structured Streaming into hourly pollutant averages
that are plotted as each micro-batch arrives.

## Architecture

1. **OpenAQ v3 REST API.** `producer.py` fetches measurements, with retries,
   exponential backoff and de-duplication.
2. **Kafka topic `openaq.data`.** Kafka and ZooKeeper run in Docker Compose.
3. **`consumer.py`** reads the topic in its own consumer group and writes
   every event to `data/openaq_backfill.csv`.
4. **Preparation.** The CSV is de-duplicated and split into 10 files.
5. **Spark Structured Streaming** reads the files as a stream (one file per
   trigger) and computes the average and count per pollutant over 1-hour
   tumbling windows with a 2-hour watermark.
6. **`foreachBatch`** draws a bar chart of the latest window after every
   micro-batch.

## Data

| | |
|---|---|
| Source | OpenAQ v3, `/locations/{id}` and `/sensors/{id}/measurements` |
| Time range | the 30 days before the run (3 Jan to 2 Feb 2026 in the committed data) |
| Locations queried | 40 (16 of them returned measurements) |
| Sensors | 52 |
| Pollutants | PM10, NO₂, PM2.5, O₃, SO₂, CO |
| Measurements | 21,446 unique hourly values (`podaci.csv`) |

Each Kafka event is a flat JSON record:

```json
{
  "mode": "backfill",
  "datetime_utc": "2026-01-23T23:00:00Z",
  "period_end_utc": "2026-01-24T00:00:00Z",
  "parameter": "so2",
  "unit": "µg/m³",
  "value": 5.65413,
  "lat": null, "lon": null,
  "sensorsId": 36414,
  "locationsId": 10871,
  "source": "openaq_v3_sensors_measurements"
}
```

## Components

**`producer.py`** walks every location, looks up its sensors, and pages
through each sensor's measurements (100 per page, at most 50 pages). The API
rate-limits aggressively, so `429` and `408` responses and timeouts are
retried with exponential backoff, and there is a short delay between requests.
Events are de-duplicated on `(location, sensor, timestamp, value)` before they
are sent to Kafka.

**`consumer.py`** reads the topic from the earliest offset in its own consumer
group and appends every event to `data/openaq_backfill.csv`. Because it
appends, running the producer twice writes the same measurements twice; the
committed file holds 48,160 rows, of which 21,446 are unique. `podaci.csv` is
the de-duplicated version that Spark reads.

**`VelikiPodaci - spark streaming.ipynb`** (written for Google Colab)
1. infers the schema once from the static CSV;
2. splits the data into 10 files and copies them one by one into a watched
   directory, 10 seconds apart, to simulate data arriving over time;
3. reads that directory with `readStream` (`maxFilesPerTrigger = 1`), parses
   timestamps, and computes the average value and count per pollutant over
   1-hour tumbling windows with a 2-hour watermark;
4. triggers every 5 seconds in `complete` output mode and, in `foreachBatch`,
   draws the averages of the most recent window.

## Running it

Requirements: Docker, Python 3.10+, and a free OpenAQ API key.

```bash
cd BigData-projekat
pip install -r ../requirements.txt
echo "OPENAQ_API_KEY=your_key" > .env

docker compose up -d          # Kafka on localhost:9092
python consumer.py            # terminal 1: reads Kafka, writes data/openaq_backfill.csv
python producer.py            # terminal 2: reads OpenAQ, writes to Kafka
```

For the Spark part, open the notebook in Google Colab, upload `podaci.csv`
to `/content/`, and run the cells in order. To run it locally instead,
replace the `/content/...` paths with local ones.

## Repository layout

```
BigData-projekat/
  docker-compose.yml                       Kafka + ZooKeeper (Confluent 7.6.1)
  producer.py                              fetches OpenAQ data, sends it to Kafka
  consumer.py                              reads Kafka, writes CSV
  VelikiPodaci - spark streaming.ipynb     Spark Structured Streaming
  data/openaq_backfill.csv                 raw consumer output (with duplicates)
podaci.csv                                 de-duplicated input for Spark
requirements.txt
```
