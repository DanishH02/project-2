#!/bin/bash
# Script per setup completo della pipeline

set -e

echo "=========================================="
echo "SETUP PIPELINE ETL CDC"
echo "=========================================="
echo ""

# Verifica che Docker sia in esecuzione
if ! docker info > /dev/null 2>&1; then
  echo "Docker non è in esecuzione. Avvia Docker e riprova."
  exit 1
fi

echo "Docker in esecuzione"
echo ""

# Avvia i servizi Docker
echo "Avvio servizi Docker Compose..."
docker-compose up -d

echo ""
echo "Attendo che tutti i servizi siano pronti (60s)..."
sleep 60

echo ""
echo "Status servizi:"
docker-compose ps

echo ""
echo "Health check PostgreSQL Source..."
docker-compose exec -T postgres-source pg_isready -U postgres || echo "PostgreSQL Source non ancora pronto"

echo ""
echo "Health check PostgreSQL DW..."
docker-compose exec -T postgres-dw pg_isready -U postgres || echo "PostgreSQL DW non ancora pronto"

echo ""
echo "Configurazione Debezium CDC..."
bash scripts/setup_debezium.sh

echo ""
echo "=========================================="
echo "SETUP COMPLETATO!"
echo "=========================================="
echo ""
echo "Servizi disponibili:"
echo "   - PostgreSQL Source:  localhost:5432"
echo "   - PostgreSQL DW:      localhost:5433"
echo "   - Kafka:              localhost:9093"
echo "   - Kafka UI:           http://localhost:8080"
echo "   - Debezium:           http://localhost:8083"
echo ""
echo "Prossimi step:"
echo "   1. Esegui il data generator:"
echo "      python src/data_generator.py"
echo ""
echo "   2. Avvia il processore Spark:"
echo "      python src/spark_processor.py"
echo ""
echo "   3. Monitora Kafka UI: http://localhost:8080"
echo ""
