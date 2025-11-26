# Makefile for Weather Data Pipeline

.PHONY: help download-data upload-hdfs upload-s3 preprocess analytics ml clean setup

help:
	@echo "Weather Data Pipeline - Available Commands:"
	@echo "  make download-data    - Download weather dataset"
	@echo "  make upload-hdfs      - Upload data to HDFS"
	@echo "  make upload-s3        - Upload data to S3 (set S3_BUCKET env var)"
	@echo "  make preprocess       - Run data preprocessing"
	@echo "  make analytics        - Run batch analytics"
	@echo "  make ml               - Train ML models"
	@echo "  make all              - Run complete pipeline"
	@echo "  make clean            - Clean output directories"

download-data:
	python scripts/download_weather_data.py --source sample --output data/weather.csv

upload-hdfs:
	bash scripts/upload_to_hdfs.sh data/weather.csv /user/hadoop/weather/data/weather.csv

upload-s3:
	@if [ -z "$(S3_BUCKET)" ]; then \
		echo "Error: S3_BUCKET environment variable not set"; \
		exit 1; \
	fi
	bash scripts/upload_to_s3.sh data/weather.csv s3://$(S3_BUCKET)/weather-data/weather.csv

preprocess:
	spark-submit --master local[*] src/preprocessing/data_preprocessing.py \
		--input data/weather.csv \
		--output data/processed \
		--format csv \
		--output-format parquet

analytics:
	spark-submit --master local[*] src/spark/batch_analytics.py \
		--input data/processed \
		--output results/analytics \
		--format parquet

ml:
	spark-submit --master local[*] \
		--packages org.apache.spark:spark-mllib_2.12:3.5.0 \
		src/ml/weather_prediction.py \
		--input data/processed \
		--output results/models \
		--format parquet

all: download-data preprocess analytics ml

clean:
	rm -rf data/*.csv data/processed results/* __pycache__/
	find . -type d -name __pycache__ -exec rm -r {} +
	find . -type f -name "*.pyc" -delete

setup:
	pip install -r requirements.txt
	@echo "Setup complete. Make sure Hadoop and Spark are installed and configured."

