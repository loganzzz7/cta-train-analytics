# CTA Train Analytics
An application that collects and analyzes real-time Chicago Transit Authority (CTA) train data.

The project uses **Kafka**, **Spark**, **HDFS**, **HBase**, and **Flask** to provide both live train information and historical delay analytics.

---

## Architecture
```text
CTA Train Tracker API
        |
        v
Python Producer
        |
        v
AWS MSK / Kafka
        |
        v
Spark Structured Streaming
       |              |
       v              v
 HDFS Raw Data    Speed Layer
      |               |
      v               v
 Spark Batch         HBase
      |               |
      v               v
 HDFS Results         |
      |               |
      v               │
    HBase -------------
          |
          v
        Flask
          |
          v
      Dashboard
```

### Speed Layer
Spark Structured Streaming consumes new CTA data from Kafka and updates live route stats in HBase.

The dashboard displays:
- Active trains
- Delayed trains
- Trains approaching stations
- Current status by route

### Batch Layer
All incoming observations are also stored in HDFS as Parquet files.

Spark periodically processes the complete historical dataset to calculate:
- Delay rate by route
- Delay rate by station
- Delays by hour
- Route activity

The results are stored in HBase for the dashboard.

---

## Data
The app polls the CTA Train Tracker API every **30 seconds** for all eight rail routes.

Each observation contains information such as:
- Observation time
- Route
- Train run number
- Destination
- Next station
- Arrival prediction
- Delay status
- Latitude / longitude
- Heading

Repeated observations of the same train are intentionally stored because they represent the train's state at different points in time.

---

## Project Structure
```text
cta-train-analytics/
├── ingestion/
│   ├── cta_poller.py
│   ├── cta_producer.py
│   ├── test_api.py
│   └── test_positions.py
│
├── streaming/
│   └── cta_stream.py
│
├── batch/
│   ├── batch_analysis.py
│   └── publish_hbase.py
│
├── scripts/
│   └── run_producer.sh
│
├── web/
│   ├── app.py
│   ├── static/
│   └── templates/
│
├── requirements.txt
└── README.md
```

---

## Running the Project
**1. Install Python dependencies:**
```bash
pip install -r requirements.txt
```

**2. Create a `.env` file containing:**
```bash
CTA_API_KEY=<your key>
```
- Since you need to apply for an API key, I will attach mine on the submission.

**3. Start the CTA → Kafka producer:**
```bash
./scripts/run_producer.sh
```

**4. Start Spark Structured Streaming:**
```bash
spark-submit \
  --master local[2] \
  --jars /usr/lib/spark/connector/lib/spark-sql-kafka-0-10_2.12-3.5.8-amzn-0.jar,/usr/lib/spark/connector/lib/spark-token-provider-kafka-0-10_2.12-3.5.8-amzn-0.jar \
  streaming/cta_stream.py
```
- Spark was run in local[2] mode because the shared YARN cluster resources were fully occupied during development.

**5. Run the batch layer:**
```bash
spark-submit --master local[2] batch/batch_analysis.py
spark-submit --master local[2] batch/publish_hbase.py
```

**6. Start the dashboard:**
```bash
/usr/bin/python3.11 web/app.py
```

---

## Design
A Lambda-style architecture with separate batch, speed, and serving layers.

- **Kafka** separates real-time data ingestion from processing.
- **HDFS** stores the raw historical master dataset.
- **Spark Structured Streaming** processes new observations for the speed layer.
- **Spark** processes the complete HDFS dataset for the batch layer.
- **HBase** serves precomputed live and historical results to the dashboard.
- **Flask** provides the API and dashboard.

---

## Limitations
- The historical data was collected during a limited time window and should not be interpreted as long-term CTA reliability statistics.
- Delay information uses the CTA API's `isDly` value, so the project analyzes whether an observation was reported as delayed rather than calculating the exact delay duration.

---

## Technologies
- Python
- Kafka / AWS MSK 
- Spark 
- Spark Structured Streaming 
- HDFS 
- HBase 
- Parquet 
- Flask 
- JavaScript / HTML / CSS

---

## AI Usage
Generative AI was used as an assistant for architecture discussion, debugging, and general documentation guidance.