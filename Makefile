cat << 'EOF' > Makefile
.PHONY: up down seed etl bronze silver gold test api pipeline

up:
	docker compose up -d

down:
	docker compose down

seed:
	python scripts/generate_data.py

bronze:
	python spark_etl/ingest_bronze.py

silver:
	python spark_etl/transform_silver.py

gold:
	python spark_etl/build_gold.py

etl: bronze silver gold

test:
	pytest -v

api:
	uvicorn api_service.main:app --host 0.0.0.0 --port 8000 --reload

pipeline: up seed etl test
EOF