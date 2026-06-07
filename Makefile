.PHONY: help install pipeline batch stream features clean rag

help:  ## show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

install:  ## install python deps
	pip install -r requirements.txt

batch:  ## run batch pipeline: raw -> gold
	python ingestion/extract.py
	python spark_jobs/bronze_to_silver.py
	python spark_jobs/silver_to_gold.py

features:  ## build vector index + feature store
	python embeddings/build_index.py
	python feature_store/build_features.py

pipeline: batch features  ## full pipeline end-to-end

rag:  ## query the RAG system (usage: make rag Q="your question")
	python rag/query.py "$(Q)"

stream:  ## start Kafka + run streaming ingestion (needs docker)
	docker compose up kafka -d
	@echo "Kafka up. Run: python streaming/consumer.py & then python streaming/producer.py"

clean:  ## wipe generated lake layers + indexes
	rm -rf data/bronze data/silver data/gold data/*.duckdb
	rm -rf vectorstore/index feature_store/data/*.parquet feature_store/data/*.db
	@echo "cleaned generated artifacts."
