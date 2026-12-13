.PHONY: up up-multi-broker down produce demo test chaos-test clean logs

up:
	docker compose up -d
	@echo "Services starting... waiting 10s for Kafka/Postgres to be ready"
	sleep 10
	@echo "Ready. Run 'docker compose ps' to verify, or 'make logs' to tail output"

# Single broker by default (see `up`) keeps the laptop resource footprint down.
# This restores the original 3-broker KRaft cluster (RF 3 / min ISR 2, survives
# one broker dying) via docker-compose.multi-broker.yml -- same services, same
# commands, just pass -f twice. See README's "Why these tools" section.
up-multi-broker:
	docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml up -d
	@echo "Services starting (multi-broker profile)... waiting 10s for Kafka/Postgres to be ready"
	sleep 10
	@echo "Ready. Run 'docker compose ps' to verify, or 'make logs' to tail output"

down:
	docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml down

logs:
	docker compose logs -f

produce:
	docker compose --profile tools run --rm producer

demo:
	streamlit run dashboard/app.py

test:
	pytest tests/ -v

chaos-test:
	pytest tests/test_chaos.py -v -m chaos

clean:
	docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml down -v
	# pgdata is a named Docker volume (removed above by `down -v`, not a host folder);
	# these are the actual gitignored host-side directories that accumulate over time.
	rm -rf bronze/ bronze_fulfillment/ checkpoints/ ivy2-cache/ airflow/logs/ great_expectations/gx/
	rm -rf bronze_cdc/ bronze_cdc_quarantine/ silver_orders_current/ ivy2-cache-cdc/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete

.DEFAULT_GOAL := help
help:
	@echo "Streaming E-Commerce Analytics Pipeline"
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@echo "  up             - Start all services (single-broker Kafka, Postgres, Spark, Airflow)"
	@echo "  up-multi-broker - Same stack with the original 3-broker Kafka cluster"
	@echo "  down       - Stop all services"
	@echo "  logs       - Tail service logs"
	@echo "  produce    - Run the event producer (stream orders)"
	@echo "  demo       - Open the Streamlit dashboard"
	@echo "  test       - Run pytest (fast, unit tests only, no Docker needed)"
	@echo "  chaos-test - Restart-resilience + gold-marts idempotence tests (requires 'make up' first)"
	@echo "  clean      - Tear down containers/volumes and remove all generated data"
