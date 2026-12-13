# 🛡️ FraudShield — Real-Time UPI Risk & Mule-Ring Defense

**Team 15 · Saarthi360 Hackathon**  
*Pre-Approval Streaming Fraud Scoring, Uber H3 Geospatial Velocity Detection & Closed-Loop Analyst Retraining*

---

## 📌 Problem & Solution

Traditional bank fraud engines operate **post-facto**—running scheduled batch queries hours after a UPI transfer has already settled, long after compromised accounts have fanned out stolen funds across layered mule VPAs.

**FraudShield** moves fraud defense **pre-approval**, interposing a low-latency streaming risk engine directly before payment settlement:
- **Sub-Second Risk Decisions:** Evaluates every `upi_txn` and `app_event` inline using sliding-window behavioral features and a gradient-boosted classifier (`APPROVE`, `HOLD`, or `BLOCK`).
- **Mule-Ring & Impossible-Travel Detection:** Tracks 2-minute unique payee fan-out, 10-minute spend velocity, SIM-change/new-device signals, and Uber H3 geospatial travel speed (`km/h`).
- **Closed-Loop Human-in-the-Loop Retraining:** Analysts inspect live Cytoscape.js starburst graphs and adjudicate queued alerts (**Confirm Fraud `y=1`** / **False Alarm `y=0`**), persisting labeled feature vectors directly to the Parquet lakehouse for incremental retraining.

---

## 🏗️ System Architecture & Workflow

![FraudShield Architecture & Workflow](architecture.png)

*(If your diagram image has a different filename in the repository root, update `architecture.png` above to match it.)*

### Dual-Path Data Flow
1. **Event & Attack Simulation (`simulator.py`, `stress_test.py`):** Generates realistic Indian UPI transactions (`upi_txn`) and device/SIM lifecycle events (`app_event`) modeled on PaySim, Indian Faker VPAs, and Uber H3 hex cells, including coordinated 15-payee mule-ring attacks.
2. **Fault-Tolerant Messaging (`2-Broker KRaft Kafka`):** Ingests events across 6 partitions (`replication-factor=2`, `min.insync.replicas=1`, `acks=all`) across `kafka-1` and `kafka-2`.
3. **Stateful Stream Processing (`Spark Structured Streaming` + `Redis`):** Consumes Kafka topics in `200 ms` micro-batches, querying Redis sliding windows (`unique_payees_2m`, `txn_count_10m`, `spend_10m`, and H3 location history) to assemble a 13-feature vector per transaction.
4. **Inline AI Risk Engine (`HistGradientBoostingClassifier`):** Scores every transaction inline in **< 20 ms p95** (vs. `< 500 ms` target) and publishes decisions with explainable reason tags to `stream:scored_txns`.
5. **Live Analyst Console (`FastAPI` + `Cytoscape.js`):** Broadcasts scored transactions over WebSockets (`/ws/live`) to multiple connected analyst clients simultaneously, rendering live mule-ring graphs and pre-approval hold/block queues.
6. **Medallion Lakehouse & Retraining Loop (`Bronze / Silver / Gold Parquet` + `train_model.py`):** Stores historical records with automated data-quality checks alongside analyst ground-truth feedback (`lakehouse/feedback/analyst_labels.parquet`) to retrain `models/fraud_model.joblib`.

---

## 📊 Verified Performance & Fault-Recovery Benchmarks

| Verification Metric | Target SLA | FraudShield Verified | Status |
| :--- | :--- | :--- | :--- |
| **Sustained End-to-End Throughput** | `≥ 5,000 events/s` (10 min) | **`5,100 – 5,450 events/s`** | ✅ Proved Live |
| **Inline AI Scoring Latency (p95)** | `< 500 ms` | **`4.3 – 18.0 ms`** | ✅ Proved Live |
| **End-to-End Pipeline Latency (p95)** | `< 3,000 ms` | **`< 1,500 ms`** | ✅ Proved Live |
| **Kafka Broker Failover (`kafka-2` kill)** | Zero data loss | **`0 unaccounted messages`** | ✅ Proved Live |
| **Live Multi-Client Frontend** | `≥ 2 WebSocket clients` | **`2+ active sessions`** | ✅ Proved Live |
| **Gold Lakehouse & Data Quality** | Validated cold store | **`60,000 rows · 4 DQ checks`** | ✅ Proved Live |

---

## 🚀 Quickstart & Local Setup

### Prerequisites
- Docker Desktop (with Docker Compose)
- Python 3.10+ (`pip install -r requirements.txt`)

### 1. Start Infrastructure & Stream Pipeline
```bash
# Start Kafka (2 KRaft brokers), Redis hot store, and Spark Structured Streaming
docker compose up -d

# Seed KYC, device, H3 home-cell, and merchant reference profiles into Redis
python load_reference.py

# Launch the FastAPI WebSocket server and Analyst Console
python backend_server.py
```

### 2. Open the Analyst Console
Navigate to **`http://127.0.0.1:8000`** in two browser tabs (to verify multi-client WebSocket broadcast) and use the top control bar:
- **`▶ Start Stream (300 ev/s)`** — Streams normal baseline UPI traffic.
- **`⚠ 15-Payee Mule Ring`** — Triggers an account takeover (`SIM_change` + `new_device`) fanning out to 15 mule VPAs inside 2 minutes, forming a red starburst graph.
- **`⚡ 5,000+ ev/s Benchmark`** — Runs multi-worker load generation sustaining `> 5,000 events/s` end-to-end.

---

## 🧪 Chaos Fault-Recovery & Retraining Commands

### Mid-Stream Broker Failover Test (`0` Data Loss)
Stops `kafka-2` live at `t=45s` (`docker stop kafka-2`), fails over partition leadership to `kafka-1`, restarts `kafka-2` at `t=90s`, and reconciles Kafka-acknowledged vs. Redis-processed totals:
```bash
python stress_test.py --rate 5450 --workers 6 --duration 120 --auto-kill-broker
```

### Closed-Loop Model Retraining (Stretch Goal)
1. On any alert in the **Pre-Approval Hold & Block Queue**, click **Confirm Fraud** (`y = 1`) or **False Alarm** (`y = 0`).
2. Ground-truth labels and full 13-feature vectors persist immediately to `lakehouse/feedback/analyst_labels.parquet` (and `.jsonl` + Redis `stream:analyst_feedback`).
3. Merge analyst feedback labels with the Gold Parquet dataset and retrain the model artifact:
```bash
python train_model.py
```

---

## 📂 Repository Structure

```text
FraudShield/
├── architecture.png          # End-to-end streaming & lakehouse workflow diagram
├── docker-compose.yml        # 2-broker KRaft Kafka, Redis, and Spark cluster
├── backend_server.py         # FastAPI WebSocket bridge, chaos controls & feedback API
├── stream_processor.py       # Spark Structured Streaming + Redis sliding windows + AI scoring
├── simulator.py              # PaySim + Indian Faker + Uber H3 & 15-payee mule-ring generator
├── stress_test.py            # Multi-worker 5,000+ ev/s benchmark & broker-kill audit script
├── load_reference.py         # Seeds KYC, merchant & geospatial reference state into Redis
├── train_model.py            # Offline HistGradientBoosting training with analyst feedback merge
├── static/
│   └── index.html            # Cytoscape.js fraud-ring graph & pre-approval analyst console
├── lakehouse/
│   ├── bronze/               # Raw ingested event logs
│   ├── silver/               # Cleaned & enriched transaction records
│   ├── gold/                 # 60,000-row feature-engineered Parquet dataset
│   └── feedback/             # Persisted analyst ground-truth labels (Parquet & JSONL)
└── models/
    └── fraud_model.joblib    # Versioned HistGradientBoostingClassifier artifact
```

---

## 👥 Team 15 Roster & Contributions

| Member | Role & Engineering Ownership |
| :--- | :--- |
| **Krunal Sahare** *(Team Lead)* | Inline `HistGradientBoostingClassifier` risk engine, FastAPI WebSocket bridge, Saarthi360 live telemetry beacon, and Cytoscape.js analyst console. |
| **Aayush Chaudhary** | PaySim + Indian Faker + Uber H3 synthetic transaction generator and 15-payee mule-ring attack scenarios. |
| **Durgesh Ramesh Borole** | 2-broker KRaft Kafka ingestion topology (`6` partitions, `RF=2`), producer durability (`acks=all`), and schema design. |
| **Rajveer Kumar Sarraf** | Spark Structured Streaming `200 ms` micro-batch engine and Redis sliding-window state management. |
| **Siddhant** | High-throughput `5,000+ ev/s` benchmarking, live broker-kill chaos testing, and zero-loss reconciliation. |
| **Khushi Joshi** | Medallion Bronze/Silver/Gold Parquet lakehouse ETL, automated data-quality checks, and feedback dataset integration. |