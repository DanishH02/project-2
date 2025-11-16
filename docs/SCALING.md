# Scalability Strategy

How to scale the pipeline from 1K to 10K+ events/second.

---

## Current State

- **Throughput:** ~1,000 events/sec
- **Setup:** Single-node Docker Compose
- **Latency:** ~30 seconds end-to-end

**Target:** 10,000 events/sec (10x)

---

## Bottlenecks

### 1. Kafka
**Capacity:** 10K+ msg/sec per broker (OK)  
**Action:** Add partitions (1 → 10), enable compression

### 2. Spark Processing (Critical)
**Capacity:** ~500-1K events/sec (single node)  
**Solution:** Deploy on cluster (10+ executors)
- Auto-scaling based on Kafka lag
- Target capacity: 20K+ events/sec

### 3. PostgreSQL DW (Main Bottleneck)
**Capacity:** ~5K writes/sec  
**Problem:** JDBC write contention, disk I/O

**Solutions:**
1. Batch optimization: increase batch size to 10K
2. Connection pooling: HikariCP with 50 connections
3. Table partitioning: partition by month
4. **Migrate to ClickHouse** (100K+ writes/sec) - Recommended

### 4. Network I/O
**Current:** ~100 Mbps  
**10x needs:** ~1 Gbps

---

## Scale-Out Architecture

### Stage 1: Current (1K msg/sec)
```
Single Docker Compose Host
├── Kafka (1 broker)
├── Spark local[*]
└── PostgreSQL DW
```

### Stage 2: Target (10K msg/sec)
```
Kubernetes Cluster
├── Kafka (3 brokers, 30 partitions)
├── Spark (10 executors, auto-scaling)
└── ClickHouse DW (distributed)
```

---

## Quick Wins

1. **Batch size tuning** (30 min): +50% throughput
2. **Kafka compression** (15 min): -40% network traffic
3. **PostgreSQL tuning** (1 hour): +30% write throughput
4. **Spark memory increase** (15 min): -50% GC time

---

## Monitoring Metrics

1. Kafka consumer lag (alert if > 10K messages)
2. Spark executor CPU (alert if > 80%)
3. PostgreSQL connections (alert if > 80)
4. End-to-end latency

---

## Cost Estimate

- **Current:** $0 (local dev)
- **Self-managed K8s:** ~$5,000/month (infra + ops)
- **Cloud-managed:** ~$2,000-3,000/month (BigQuery/Dataproc)

**Winner:** Cloud-managed (less ops, elastic)
