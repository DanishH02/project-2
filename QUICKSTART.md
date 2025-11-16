# Quick Start

Start the pipeline in 5 minutes.

## Prerequisites

- Docker Desktop
- Python 3.9+
- **Java 11+** (required by PySpark)
- 8GB RAM
- 20GB disk

**Install Java:**
```bash
sudo apt install openjdk-11-jdk
```

## Step 1: Setup

```bash
# Clone repository
git clone <your-repo-url>
cd project-2

# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Start infrastructure
bash scripts/setup_all.sh
```

This command:
1. Starts PostgreSQL source and data warehouse
2. Starts Kafka + Zookeeper
3. Starts Debezium Connect
4. Configures CDC connector automatically

**Expected output:**
```
Setup complete!
Available services:
- PostgreSQL Source:  localhost:5432
- PostgreSQL DW:      localhost:5433
- Kafka:              localhost:9093
- Kafka UI:           http://localhost:8080
- Debezium:           http://localhost:8083
```

## Step 2: Verify Setup

```bash
# Check service status
bash scripts/check_pipeline.sh

# Or
docker-compose ps
```

All services must be UP.

## Step 3: Start Data Generator

**Terminal 1:**
```bash
# Activate virtual environment
source venv/bin/activate

python src/data_generator.py
```

**Expected output:**
```
Data Generator starting
Connected to source database
Initializing base data...
Base data initialized
Starting simulation for 600 seconds
Order created: 1 (€127.45)
Order 1: pending -> processing
Product Laptop: €899.99 -> €1079.99
```

Leave this terminal running.

## Step 4: Start Spark Processor

**Terminal 2:**
```bash
# Activate virtual environment
source venv/bin/activate

python src/spark_processor.py
```

**Expected output:**
```
SPARK CDC PROCESSOR - Real-Time ETL Pipeline
Initializing Spark Session...
Spark Session initialized
Connecting to Kafka: localhost:9093
Kafka Stream connected
Parsing CDC events...
Starting streaming pipeline...
All streaming queries started
Waiting for CDC events...
Writing batch 0 to dim_customers: 5 records
Writing batch 1 to fact_orders: 3 records
```

## End-to-End Verification

### Option A: Kafka UI

```bash
# Open browser
open http://localhost:8080
```

Navigate to Topics -> `cdc.events` -> Messages.  
You should see CDC events in real-time.

### Option B: Query Data Warehouse

```bash
# Connect to DW
docker-compose exec postgres-dw psql -U postgres -d warehouse_db

# Example queries:
SELECT COUNT(*) FROM dim_customers;
SELECT COUNT(*) FROM fact_orders;
SELECT * FROM fact_orders ORDER BY processed_at DESC LIMIT 5;

# Exit
\q
```

## Success!

If you see:
- Data generator creating orders
- Kafka UI showing messages in `cdc.events`
- Spark processing batches
- PostgreSQL DW containing records

**The pipeline works!**

---

## Monitoring

```bash
# Pipeline status
bash scripts/check_pipeline.sh

# All service logs
docker-compose logs -f

# Specific logs
docker-compose logs -f kafka
docker-compose logs -f debezium
```

## Stop & Cleanup

```bash
# Stop services (keep data)
docker-compose stop

# Stop + remove data
make clean
```

## Troubleshooting

### Debezium not ready
```bash
# Wait 60-90 seconds after docker-compose up
# Check logs
docker-compose logs debezium

# Restart Debezium
docker-compose restart debezium
bash scripts/setup_debezium.sh
```

### Kafka connection refused
```bash
# Check Kafka
docker-compose ps kafka

# Restart
docker-compose restart kafka
```

### Spark not receiving events
```bash
# Check events in Kafka
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic cdc.events \
  --from-beginning \
  --max-messages 5

# Check Debezium connector
curl http://localhost:8083/connectors/postgres-source-connector/status
```

---

## Useful Commands

```bash
make setup       # Complete setup
make start       # Start services
make stop        # Stop services
make status      # Check status
make clean       # Clean all
make logs        # Show logs
```
