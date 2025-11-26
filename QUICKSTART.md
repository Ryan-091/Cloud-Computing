# Quick Start Guide

This guide will help you get started with the weather data pipeline quickly.

## Prerequisites Checklist

- [ ] Python 3.8+ installed
- [ ] Java 8+ installed (for Hadoop/Spark)
- [ ] Hadoop installed (for HDFS) OR access to cloud storage (S3, GCS)
- [ ] Spark 3.0+ installed
- [ ] (Optional) Kaggle API credentials for dataset download

## Local Setup (5 minutes)

### 1. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 2. Generate Sample Data

If you don't have the Kaggle dataset, generate sample data:

```bash
python scripts/download_weather_data.py --source sample --output data/weather.csv
```

This creates a sample weather dataset with 10,000 records.

### 3. Run Local Pipeline

**Option A: Using Make (Recommended)**

```bash
# Run complete pipeline
make all

# Or step by step:
make download-data
make preprocess
make analytics
make ml
```

**Option B: Manual Steps**

```bash
# 1. Preprocess data
spark-submit --master local[*] src/preprocessing/data_preprocessing.py \
  --input data/weather.csv \
  --output data/processed \
  --format csv \
  --output-format parquet

# 2. Run analytics
spark-submit --master local[*] src/spark/batch_analytics.py \
  --input data/processed \
  --output results/analytics \
  --format parquet

# 3. Train ML models
spark-submit --master local[*] \
  --packages org.apache.spark:spark-mllib_2.12:3.5.0 \
  src/ml/weather_prediction.py \
  --input data/processed \
  --output results/models \
  --format parquet
```

## Cloud Setup (AWS EMR Example)

### 1. Create EMR Cluster

```bash
aws emr create-cluster \
  --name "Weather Pipeline" \
  --release-label emr-6.15.0 \
  --instance-type m5.xlarge \
  --instance-count 3 \
  --applications Name=Hadoop Name=Spark \
  --ec2-attributes KeyName=your-key-pair
```

### 2. Upload Code to S3

```bash
aws s3 cp . s3://your-bucket/weather-pipeline/ --recursive --exclude "*.csv" --exclude "data/*"
```

### 3. Upload Data to S3

```bash
aws s3 cp data/weather.csv s3://your-bucket/weather-data/input/weather.csv
```

### 4. Submit Jobs to EMR

```bash
# SSH into EMR master node first
ssh hadoop@<emr-master-node>

# Download code from S3
aws s3 sync s3://your-bucket/weather-pipeline/ ./

# Run preprocessing
spark-submit --master yarn \
  src/preprocessing/data_preprocessing.py \
  --input s3://your-bucket/weather-data/input/weather.csv \
  --output s3://your-bucket/weather-data/processed \
  --format csv \
  --output-format parquet
```

## Troubleshooting

### Issue: "Hadoop not found"
**Solution**: Set `HADOOP_HOME` environment variable or install Hadoop.

### Issue: "Spark not found"
**Solution**: Set `SPARK_HOME` environment variable.

### Issue: "Out of memory"
**Solution**: Reduce data size or increase executor memory:
```bash
spark-submit --executor-memory 8g --driver-memory 4g ...
```

### Issue: "Module not found"
**Solution**: Install missing dependencies:
```bash
pip install <module-name>
```

## Next Steps

1. **Customize Configuration**: Edit `config/application.properties`
2. **Add Your Data**: Upload your weather dataset
3. **Extend Analytics**: Modify `src/spark/batch_analytics.py`
4. **Tune ML Models**: Adjust parameters in `src/ml/weather_prediction.py`

## Example Outputs

After running the pipeline, you'll find:

- **Processed Data**: `data/processed/` (Parquet format)
- **Analytics Results**: `results/analytics/` (Summary statistics)
- **ML Models**: `results/models/` (Trained models)
- **Anomalies**: `results/anomalies/` (Anomaly detection results)

## Need Help?

- Check the main [README.md](README.md) for detailed documentation
- Review configuration files in `config/`
- Examine example scripts in `scripts/`

