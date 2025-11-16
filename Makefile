.PHONY: help setup start stop logs status test clean

help:
	@echo "=========================================="
	@echo "Pipeline ETL CDC - Comandi Disponibili"
	@echo "=========================================="
	@echo ""
	@echo "  make setup      - Setup completo infrastruttura"
	@echo "  make start      - Avvia tutti i servizi"
	@echo "  make stop       - Ferma tutti i servizi"
	@echo "  make logs       - Mostra logs servizi"
	@echo "  make status     - Verifica status pipeline"
	@echo "  make test       - Esegui test pipeline"
	@echo "  make clean      - Pulisci tutti i dati"
	@echo "  make generator  - Avvia data generator"
	@echo "  make processor  - Avvia Spark processor"
	@echo ""

setup:
	@echo "🚀 Setup infrastruttura..."
	@bash scripts/setup_all.sh

start:
	@echo "▶️  Avvio servizi..."
	@docker-compose up -d
	@echo "✅ Servizi avviati"
	@make status

stop:
	@echo "⏹️  Arresto servizi..."
	@docker-compose stop
	@echo "✅ Servizi arrestati"

logs:
	@docker-compose logs -f

logs-kafka:
	@docker-compose logs -f kafka

logs-debezium:
	@docker-compose logs -f debezium

status:
	@bash scripts/check_pipeline.sh

test:
	@echo "🧪 Esecuzione test..."
	@bash scripts/check_pipeline.sh

clean:
	@echo "🗑️  Pulizia dati..."
	@bash scripts/teardown.sh

generator:
	@echo "🎲 Avvio data generator..."
	@python src/data_generator.py

processor:
	@echo "⚡ Avvio Spark processor..."
	@python src/spark_processor.py

install:
	@echo "📦 Installazione dipendenze Python..."
	@pip install -r requirements.txt
	@echo "✅ Dipendenze installate"

kafka-ui:
	@echo "🌐 Apro Kafka UI..."
	@xdg-open http://localhost:8080 || open http://localhost:8080

debezium-api:
	@echo "🔌 Connettori Debezium:"
	@curl -s http://localhost:8083/connectors | jq .

