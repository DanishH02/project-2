# Real-Time ETL Pipeline with CDC

End-to-end ETL pipeline implementing Change Data Capture in real-time using Apache Spark (PySpark).

---

## Overview

System that captures changes from a transactional PostgreSQL database and loads them into a data warehouse for analytics, using:

- **CDC:** Debezium with log-based approach (PostgreSQL WAL)
- **Message Queue:** Apache Kafka for decoupling
- **Processing:** Apache Spark Structured Streaming
- **Data Warehouse:** PostgreSQL with star schema

---

## Architecture

```
PostgreSQL Source (WAL) 
    ↓
Debezium CDC
    ↓  
Apache Kafka (topic: cdc.events)
    ↓
PySpark Streaming (micro-batch 5s)
    ↓
PostgreSQL Data Warehouse (star schema)
```

**End-to-end latency:** 10-30 seconds  
**Delivery:** At-least-once with idempotent upsert

---

## Quick Setup

```bash
# Install Java (required by PySpark)
sudo apt install openjdk-11-jdk

# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Start infrastructure (Docker)
bash scripts/setup_all.sh

# Terminal 1: Data Generator
source venv/bin/activate
python src/data_generator.py

# Terminal 2: Spark Processor
source venv/bin/activate
python src/spark_processor.py
```

**Monitoring:**
- Kafka UI: http://localhost:8080
- Debezium: http://localhost:8083

---

## Components

### 1. Source Database (PostgreSQL)
Transactional OLTP database simulating an e-commerce:
- **Tables:** customers, products, orders, order_items
- **CDC Config:** `wal_level=logical`, `REPLICA IDENTITY FULL`
- **Schema:** `src/source_db/init_schema.sql`

### 2. Change Data Capture (Debezium)
Captures changes from PostgreSQL WAL:
- **Approach:** Log-based (no polling, no triggers)
- **Latency:** <100ms from transaction
- **Events:** JSON with before/after/op/timestamp
- **Setup:** `scripts/setup_debezium.sh`

**Why log-based?**
- Zero impact on operational database
- Captures delete events (tombstone)
- Maintains transactional order
- Minimal latency

### 3. Message Queue (Kafka)
Buffer and decoupling producer/consumer:
- **Topic:** `cdc.events`
- **Persistence:** Events on disk, 7 days retention
- **Delivery:** At-least-once with automatic retry

**Why Kafka?**
- Massive throughput (millions msg/sec)
- Replay capability for reprocessing events
- Horizontal scalability with partitioning

### 4. Stream Processing (PySpark)
Consumes from Kafka, transforms, validates, loads into DW:
- **Mode:** Structured Streaming (micro-batch 5s)
- **Processing:** Parse CDC JSON, transformations, enrichment
- **Fault tolerance:** Automatic checkpointing
- **Code:** `src/spark_processor.py`

**Features:**
- Graceful handling of malformed input
- Schema evolution handling
- Parallel processing multi-tables
- Idempotent upsert in DW

### 5. Data Warehouse (PostgreSQL)
Analytics storage with star schema:
- **Design:** Dimension tables + Fact tables
- **Dimensions:** dim_customers, dim_products, dim_date
- **Facts:** fact_orders, fact_order_items
- **Aggregations:** Pre-computed for performance
- **Schema:** `src/warehouse/init_schema.sql`

**Why star schema?**
- 10x faster analytics queries
- Business user-friendly
- Easy maintenance

---

## Main Trade-offs

### CDC: Log-based vs Polling

**Choice:** Debezium log-based

| Aspect | Log-based | Polling |
|---------|-----------|---------|
| Latency | <100ms | Seconds/minutes |
| DB Impact | Minimal | High |
| Delete tracking | Yes | No |
| Complexity | Medium | Low |

### Processing: Spark vs Flink

**Choice:** PySpark

| Aspect | Spark | Flink |
|---------|-------|-------|
| Latency | ~5s (micro-batch) | <1s (true streaming) |
| Ecosystem | Mature | Less mature |
| Python support | Excellent | Limited |
| Learning curve | Medium | High |

### Delivery: At-least-once vs Exactly-once

**Choice:** At-least-once with idempotency

**Rationale:**
- Simple to implement
- No performance overhead
- Duplicates handled with upsert (INSERT ON CONFLICT UPDATE)

**Exactly-once** would require:
- Kafka transactions
- PostgreSQL 2-phase commit
- ~20-30% overhead

---

## Scalability

### Current Situation
- **Setup:** Single-node Docker Compose
- **Throughput:** ~1,000 events/sec
- **Latency:** ~30s end-to-end

### Bottleneck for 10x Growth

**1. PostgreSQL DW (critical)**
- Capacity: ~5K writes/sec
- Solution: Migration to ClickHouse (100K+ writes/sec)

**2. Spark Processing**
- Capacity: ~500-1K events/sec (single node)
- Solution: Deploy on cluster (10+ executors)

**3. Kafka (OK)**
- Capacity: 10K+ msg/sec
- Action: Increase partitions (1 → 10)

See `docs/SCALING.md` for details.

---

## Fault Tolerance

**Failure Scenarios:**

| Scenario | Impact | Recovery |
|----------|--------|----------|
| Kafka down | Events buffered | Automatic replay |
| Spark crash | Batch reprocessed | From checkpoint |
| PostgreSQL DW down | Spark retry | Events in Kafka |
| Network partition | Buffering | Automatic reconnect |

**Recovery Time:** <2 minutes (automatic)  
**Data Loss:** Zero (at-least-once)

---

## Schema Evolution

**Change handling:**
- Add column: Spark handles with default NULL
- Rename column: Field ignored, no errors
- Change type: Requires Spark schema update

**Best practice:** Schema registry (Avro/Protobuf) for production

---

## Monitoring

**Critical metrics:**
1. Kafka consumer lag
2. Spark batch duration
3. PostgreSQL connections
4. End-to-end latency

**Tools:**
- Script: `bash scripts/check_pipeline.sh`
- Kafka UI: http://localhost:8080
- Debezium API: http://localhost:8083

---

## Project Structure

```
project-2/
├── README.md
├── QUICKSTART.md
├── ARCHITECTURE.md
├── .env
├── requirements.txt
├── docker-compose.yml
├── Makefile
│
├── src/
│   ├── config.py
│   ├── data_generator.py
│   ├── spark_processor.py
│   ├── source_db/init_schema.sql
│   └── warehouse/init_schema.sql
│
├── scripts/
│   ├── setup_all.sh
│   ├── setup_debezium.sh
│   ├── check_pipeline.sh
│   └── teardown.sh
│
└── docs/
    ├── SCALING.md
    └── TRADE_OFFS.md
```

---

## Known Limitations

1. **Latency:** Minimum ~10s (micro-batch overhead)
2. **DW Throughput:** ~5K writes/sec (PostgreSQL limit)
3. **Single-node:** No high availability
4. **Semantics:** At-least-once (possible duplicates)

---

## Useful Commands

```bash
make setup       # Complete setup
make start       # Start services
make stop        # Stop services
make status      # Check status
make clean       # Clean all
```

---

## Documentation

- `QUICKSTART.md` - Quick start guide
- `ARCHITECTURE.md` - Detailed design
- `docs/SCALING.md` - Scalability strategy
- `docs/TRADE_OFFS.md` - Architectural decisions
