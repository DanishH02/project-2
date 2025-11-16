# Architectural Trade-offs

Key design decisions and their rationale.

---

## 1. CDC: Log-Based vs Polling

**Choice:** Log-based (Debezium + PostgreSQL WAL)

**Why:**
- Latency <100ms (vs seconds with polling)
- Zero DB impact (no continuous queries)
- Captures deletes (tombstone events)
- Maintains transactional order

**Trade-off:** Complex setup vs performance gain

---

## 2. Message Queue: Kafka

**Choice:** Apache Kafka

**Why:**
- Massive throughput (millions msg/sec)
- Replay capability
- Mature ecosystem

**Trade-off:** Operational complexity vs scalability

**Rejected alternatives:**
- RabbitMQ: lower throughput, no replay
- Pulsar: less mature ecosystem

---

## 3. Processing: Spark

**Choice:** Apache Spark (PySpark)

**Why:**
- Unified batch + streaming API
- Excellent Python support
- Large ecosystem and community

**Trade-off:** Micro-batch latency (~5s) vs ease of use

**Rejected alternatives:**
- Flink: lower latency but steeper learning curve
- Kafka Streams: Java only, no Python

---

## 4. Data Warehouse: PostgreSQL

**Choice:** PostgreSQL (short-term)

**Why:**
- Same as source DB (familiar)
- Zero additional setup
- ACID compliance

**Trade-off:** Limited scalability (~5K writes/sec)

**Future:** Migrate to ClickHouse for 100K+ writes/sec

---

## 5. Delivery: At-Least-Once

**Choice:** At-least-once with idempotent upsert

**Why:**
- Simple implementation
- No performance overhead
- Duplicates handled via INSERT ON CONFLICT

**Trade-off:** Possible duplicates vs simplicity

**Exactly-once would require:**
- Kafka transactions + 2PC
- 20-30% performance penalty

---

## 6. Streaming: Micro-batch (5s)

**Choice:** 5-second micro-batches

**Why:**
- Good balance latency/throughput
- Automatic fault tolerance
- Efficient resource usage

**Trade-off:** Minimum 10s latency vs operational simplicity

---

## Summary

| Aspect | Choice | Alternative | Trade-off |
|--------|--------|-------------|-----------|
| CDC | Log-based | Polling | Complexity vs Performance |
| Queue | Kafka | RabbitMQ | Scalability vs Simplicity |
| Processing | Spark | Flink | Ease of use vs Latency |
| DW | PostgreSQL | ClickHouse | Setup vs Performance |
| Semantics | At-least-once | Exactly-once | Simplicity vs Guarantees |

---

## When to Change

**PostgreSQL → ClickHouse:**
- When write throughput > 5K/sec sustained
- Or analytics queries > 10s

**At-least-once → Exactly-once:**
- When business requires zero duplicates
- Or compliance/audit needed

**Spark → Flink:**
- When latency requirement < 1s
- Or complex event processing needed

---

## Lessons Learned

**Good decisions:**
- Kafka for decoupling
- Star schema for analytics
- Docker Compose for dev setup
- Idempotent writes

**Could improve:**
- Add schema registry (Avro)
- Add metrics (Prometheus)
- Add integration tests
- CI/CD pipeline
