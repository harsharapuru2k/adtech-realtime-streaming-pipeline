# Ad Tech Real-Time Streaming Pipeline

A production-grade real-time stream processing pipeline built on Apache Flink and Amazon Kinesis that performs sub-second ad attribution by joining live ad impression and click streams using a 30-second stateful time window.

## Key Highlights

- Cut ad attribution latency to under a second on live click and impression streams by building a 30-second stateful window join on Amazon Kinesis with Apache Flink.
- Made the pipeline fault-tolerant and production-ready by configuring exactly-once semantics, checkpointing, and auto-scaling on Amazon Managed Flink.

---

## Architecture

```
                        +---------------------+
                        |  Mock Data Generator |
                        |   (mock_data_gen.py) |
                        +----------+----------+
                                   |
               +-------------------+--------------------+
               |                                        |
    +----------v-----------+             +--------------v----------+
    |  Kinesis Data Stream  |             |  Kinesis Data Stream     |
    |  AdImpressionsStream  |             |  ClicksStreamInput       |
    +----------+-----------+             +--------------+-----------+
               |                                        |
               +-------------------+--------------------+
                                   |
                      +------------v-----------+
                      |   Amazon Managed Flink  |
                      |   (Apache Flink 1.20)   |
                      |                         |
                      |  PyFlink Table API      |
                      |  - Watermark: 5s lag    |
                      |  - Interval Join: +-30s  |
                      |  - Exactly-once          |
                      +------------+-----------+
                                   |
                      +------------v-----------+
                      |  Kinesis Data Stream   |
                      |  AdResultantOutput     |
                      +------------------------+
                                   |
                      +------------v-----------+
                      |  Downstream Consumers  |
                      |  (Analytics / Storage) |
                      +------------------------+
```

---

## Tech Stack

| Layer             | Technology                                     |
|-------------------|------------------------------------------------|
| Stream Processing | Apache Flink 1.20 (PyFlink Table API)          |
| Message Broker    | Amazon Kinesis Data Streams                    |
| Managed Runtime   | Amazon Managed Service for Apache Flink        |
| Connector         | flink-connector-kinesis 4.3.0-1.19             |
| Build Tool        | Apache Maven (fat-jar via maven-shade-plugin)  |
| Language          | Python 3.x                                     |
| Infrastructure    | AWS (IAM, Kinesis, Managed Flink)              |

---

## Prerequisites

### AWS Setup

1. **AWS Account** with the following IAM permissions:
   - `kinesis:PutRecord`, `kinesis:GetRecords`, `kinesis:DescribeStream`
   - `kinesisanalytics:CreateApplication`, `kinesisanalytics:StartApplication`
   - `logs:CreateLogGroup`, `logs:CreateLogDelivery`

2. **Three Kinesis Data Streams** in `us-east-1`:
   - `AdImpressionsStreamInput` — source for ad impression events
   - `ClicksStreamInput` — source for ad click events
   - `AdResultantOutput` — sink for the joined attribution output

3. **Amazon Managed Flink Application** created with:
   - Runtime: Apache Flink 1.20
   - Application artifact uploaded to S3 (see Build section)

### Local Development

- Python 3.8+
- Apache Maven 3.6+
- `boto3` installed (`pip install boto3`)
- AWS CLI configured with valid credentials (`aws configure`)
- PyFlink dependencies JAR (built via Maven, see below)

---

## Project Structure

```
adtech-realtime-streaming-pipeline/
|-- main.py                      # Core Flink streaming application (PyFlink Table API)
|-- mock_data_gen.py             # Kinesis producer to simulate live impression/click events
|-- application_properties.json  # Stream names and AWS region config for Managed Flink
|-- pom.xml                      # Maven build: packages Kinesis connector into fat-jar
|-- assembly/
|   +-- assembly.xml             # Maven assembly descriptor: bundles Python + jar into zip
+-- README.md
```

---

## How the Pipeline Works

### Step 1 — Data Ingestion

`mock_data_gen.py` simulates two concurrent real-world event streams and publishes them to Kinesis:

- **Ad Impression events** are generated for each ad served, containing `ad_id`, `campaign_id`, `publisher_id`, `bid_price`, device and geo metadata, and an ISO-8601 `event_time`.
- **Ad Click events** are generated with a 60% probability for each impression, with a simulated click delay of 0–30 seconds after the impression.

Both streams use `ad_id` as the Kinesis partition key to co-locate related records on the same shard.

### Step 2 — Stream Ingestion in Flink

`main.py` registers two Flink source tables backed by the Kinesis connector:

- Each table declares an `event_time` field of type `TIMESTAMP(3)`.
- A **watermark** of 5 seconds (`WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND`) is applied to both tables, allowing Flink to handle slight network or ingestion delays while still advancing the event-time clock.

### Step 3 — Stateful Time-Bounded Interval Join

The core business logic is a **Flink SQL interval join** between the impressions and clicks tables:

```sql
INSERT INTO joined_output
SELECT
    i.ad_id,
    i.impression_id,
    i.campaign_id,
    i.publisher_id,
    i.event_time AS impression_time,
    CAST(c.event_time AS TIMESTAMP(3)) AS click_time,
    i.geo_location,
    i.platform,
    i.device_type,
    i.bid_price,
    c.click_price
FROM ad_impressions i
JOIN ad_clicks c
ON i.ad_id = c.ad_id
AND c.event_time BETWEEN i.event_time - INTERVAL '30' SECOND
                     AND i.event_time + INTERVAL '30' SECOND
```

Flink maintains state for impression events and matches any click that arrives within the 30-second window around the impression time. This window was chosen to capture realistic click-through delays in ad serving while preventing false attributions from late-arriving clicks on unrelated ad display cycles.

### Step 4 — Output

Joined, attributed ad records are written to the `AdResultantOutput` Kinesis stream in JSON format for downstream systems (data lake, real-time dashboards, billing pipelines, etc.).

---

## Setup and Deployment

### 1. Build the Dependency JAR and Application ZIP

The Flink Kinesis connector must be packaged as a fat-jar and then bundled with the Python code into a zip for upload to Managed Flink.

```bash
# From the project root
mvn clean package
```

This produces `target/ad-flink-streaming-1.0.0.zip`, which contains:
- `pyflink-dependencies.jar` — shaded fat-jar with the Kinesis connector
- `main.py` and `application_properties.json`

### 2. Upload the Application Artifact to S3

```bash
aws s3 cp target/ad-flink-streaming-1.0.0.zip s3://<your-s3-bucket>/flink-apps/adtech-streaming/
```

### 3. Configure the Managed Flink Application

In the AWS Console (or via CLI), update your Managed Flink application:

- **Application code location**: point to the S3 zip path above
- **Application properties**: paste the contents of `application_properties.json`, updating `stream.name` and `aws.region` to match your actual Kinesis stream names and region.

```json
[
  {
    "PropertyGroupId": "kinesis.analytics.flink.run.options",
    "PropertyMap": {
      "python": "main.py",
      "jarfile": "lib/pyflink-dependencies.jar"
    }
  },
  {
    "PropertyGroupId": "AdImpressionsStream",
    "PropertyMap": {
      "stream.name": "AdImpressionsStreamInput",
      "aws.region": "us-east-1"
    }
  },
  {
    "PropertyGroupId": "AdClicksStream",
    "PropertyMap": {
      "stream.name": "ClicksStreamInput",
      "aws.region": "us-east-1"
    }
  },
  {
    "PropertyGroupId": "AdDestinationStream",
    "PropertyMap": {
      "stream.name": "AdResultantOutput",
      "aws.region": "us-east-1"
    }
  }
]
```

### 4. Start the Managed Flink Application

```bash
aws kinesisanalyticsv2 start-application \
  --application-name <your-app-name> \
  --run-configuration '{"ApplicationRestoreConfiguration": {"ApplicationRestoreType": "SKIP_RESTORE_FROM_SNAPSHOT"}}'
```

### 5. Simulate Live Event Traffic

In a separate terminal, run the mock data generator to start producing impression and click events:

```bash
pip install boto3
python mock_data_gen.py
```

The generator publishes one impression every 2 seconds, with a 60% chance of a matching click event arriving 0–30 seconds later.

### 6. Verify Output

Read records from the output stream to confirm the join is producing attributed records:

```bash
aws kinesis get-shard-iterator \
  --stream-name AdResultantOutput \
  --shard-id shardId-000000000000 \
  --shard-iterator-type LATEST

aws kinesis get-records --shard-iterator <iterator>
```

---

## Key Design Decisions

### Interval Join over a Tumbling Window Join

A standard tumbling window join would bucket events into fixed time slots (e.g., every 60 seconds) and join records that fall in the same bucket. This approach breaks attribution for clicks that arrive just after a window boundary, even when the click occurred only seconds after the impression. The interval join solves this by joining on a per-event time range (`-30s to +30s` relative to the impression), which correctly handles boundary cases and produces more accurate attribution.

### Watermark Strategy (5-second lag)

Watermarks of 5 seconds allow the pipeline to tolerate minor ingestion delays and out-of-order events without holding state open indefinitely. A larger watermark would increase accuracy for late-arriving events at the cost of higher end-to-end latency. 5 seconds was chosen as the balance point for a sub-second SLA on attributed output.

### Table API vs. DataStream API

The PyFlink Table API (SQL) was chosen over the lower-level DataStream API for this pipeline because the interval join operation is natively and efficiently supported in Flink SQL, producing optimized operator graphs without requiring manual state management. For more complex stateful logic (e.g., session window bets processing), the DataStream API with `KeyedProcessFunction` is more appropriate.

### Kinesis as Both Source and Sink

Using Kinesis for both source and sink keeps the pipeline stateless from an infrastructure perspective. It allows multiple downstream consumers to read the attributed output stream independently (fan-out) and decouples the attribution pipeline from the eventual storage layer (S3, Redshift, DynamoDB, etc.).
