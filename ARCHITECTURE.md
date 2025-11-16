# System Architecture

## Overview

Real-time ETL pipeline that captures changes from a transactional database and loads them into a data warehouse for analytics.

---

## Components

### 1. Source Database (PostgreSQL)
- **Role:** OLTP transactional database
- **Config:** WAL level = logical for CDC
- **Schema:** E-commerce (customers, products, orders, order_items)

### 2. CDC (Debezium)
- **Role:** Captures changes from PostgreSQL WAL
- **Output:** JSON events to Kafka
- **Latency:** <100ms from transaction

### 3. Message Queue (Kafka)
- **Role:** Buffer and decoupling
- **Topic:** `cdc.events`
- **Persistence:** Events on disk for replay

### 4. Stream Processor (Apache Spark)
- **Role:** Consumes from Kafka, transforms, writes to DW
- **Mode:** Structured Streaming (micro-batch 5s)
- **Features:** Parse CDC, validation, fault tolerance

### 5. Data Warehouse (PostgreSQL)
- **Role:** Analytics storage with star schema
- **Design:** Dimension tables + Fact tables
- **Schema:** Optimized for BI queries

---

## Data Flow

```
1. App inserts/modifies data in PostgreSQL Source
2. PostgreSQL writes to Write-Ahead Log (WAL)
3. Debezium reads WAL and creates CDC events
4. Events published to Kafka topic 'cdc.events'
5. Spark consumes from Kafka (batch every 5s)
6. Spark transforms and validates data
7. Spark writes to PostgreSQL Data Warehouse
8. Data available for analytics queries
```

**Total latency:** ~10-30 seconds (at-least-once delivery)

---

## Delivery Semantics

**At-Least-Once with Idempotency:**

- Debezium: offset tracking → automatic retry
- Kafka: persistence + replication
- Spark: checkpoint → automatic recovery
- DW: upsert (INSERT ON CONFLICT UPDATE) → idempotent

Possible duplicates handled via upsert based on primary key.

---

## Fault Tolerance

**Failure Scenarios:**

1. **Kafka down:** Events buffered, automatic replay on restart
2. **Spark crash:** Recovery from checkpoint, reprocess failed batch
3. **PostgreSQL DW down:** Spark retry, events remain in Kafka
4. **Network partition:** Automatic reconnect

**Checkpoint Spark:**
- Location: `/tmp/spark-checkpoints/{table}`
- Saves: Kafka offsets + streaming state
- Recovery: Automatic on restart

---

## Schema Evolution

**Source schema change handling:**

- Add column: Spark handles with default NULL
- Rename column: Field ignored, no errors
- Change type: Requires Spark schema update

**Best Practice:** Use schema registry (Avro/Protobuf) for production.

---

## Monitoring

**Key metrics to track:**

1. **Kafka consumer lag** → Indicates processing backlog
2. **Spark batch duration** → Performance indicator
3. **PostgreSQL connection count** → Resource usage
4. **End-to-end latency** → User experience

**Tools:**
- Kafka UI: http://localhost:8080
- Debezium API: http://localhost:8083
- Script: `bash scripts/check_pipeline.sh`

---

## Known Limitations

1. **Latency:** Minimum ~10s (micro-batch overhead)
2. **DW Throughput:** ~5K writes/sec max (PostgreSQL limit)
3. **Single-node:** No high availability
4. **Semantics:** At-least-once (no exactly-once)

See `docs/SCALING.md` for improvement strategies.
