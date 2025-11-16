#!/bin/bash
# Script per configurare Debezium connector per PostgreSQL CDC

set -e

echo "Configurazione Debezium CDC Connector..."

# Attendi che Debezium sia pronto
echo "Attendo che Debezium sia pronto..."
until curl -f -s http://localhost:8083/ > /dev/null; do
  echo "   Debezium non ancora pronto, attendo..."
  sleep 5
done

echo "Debezium pronto!"

# Configura il connector PostgreSQL
echo "Creazione connector PostgreSQL..."

curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d '{
  "name": "postgres-source-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres-source",
    "database.port": "5432",
    "database.user": "postgres",
    "database.password": "postgres",
    "database.dbname": "source_db",
    "database.server.name": "source_db",
    "table.include.list": "public.customers,public.products,public.orders,public.order_items",
    "plugin.name": "pgoutput",
    "publication.autocreate.mode": "filtered",
    "topic.prefix": "cdc",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",
    "transforms": "route",
    "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
    "transforms.route.regex": "cdc.public.(.*)",
    "transforms.route.replacement": "cdc.events"
  }
}'

echo ""
echo "Connector configurato!"
echo ""
echo "Verifica status connector:"
curl -s http://localhost:8083/connectors/postgres-source-connector/status | jq .

echo ""
echo "Setup Debezium completato!"
echo "Eventi CDC verranno pubblicati su topic Kafka: cdc.events"
