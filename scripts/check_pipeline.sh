#!/bin/bash
# Script per verificare lo stato della pipeline

echo "=========================================="
echo "PIPELINE STATUS CHECK"
echo "=========================================="
echo ""

echo "Docker Containers:"
docker-compose ps
echo ""

echo "Kafka Topics:"
docker-compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list
echo ""

echo "Debezium Connectors:"
curl -s http://localhost:8083/connectors | jq .
echo ""

echo "Debezium Connector Status:"
curl -s http://localhost:8083/connectors/postgres-source-connector/status | jq .
echo ""

echo "Kafka Topic Messages (sample):"
docker-compose exec -T kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic cdc.events \
  --from-beginning \
  --max-messages 5 \
  --timeout-ms 5000 2>/dev/null || echo "Nessun messaggio ancora presente"
echo ""

echo "PostgreSQL Source - Record count:"
docker-compose exec -T postgres-source psql -U postgres -d source_db -c "\
  SELECT 'customers' as table, COUNT(*) as count FROM customers \
  UNION ALL \
  SELECT 'products', COUNT(*) FROM products \
  UNION ALL \
  SELECT 'orders', COUNT(*) FROM orders \
  UNION ALL \
  SELECT 'order_items', COUNT(*) FROM order_items;"
echo ""

echo "PostgreSQL DW - Record count:"
docker-compose exec -T postgres-dw psql -U postgres -d warehouse_db -c "\
  SELECT 'dim_customers' as table, COUNT(*) as count FROM dim_customers \
  UNION ALL \
  SELECT 'dim_products', COUNT(*) FROM dim_products \
  UNION ALL \
  SELECT 'fact_orders', COUNT(*) FROM fact_orders \
  UNION ALL \
  SELECT 'fact_order_items', COUNT(*) FROM fact_order_items;"
echo ""

echo "Check completato!"
