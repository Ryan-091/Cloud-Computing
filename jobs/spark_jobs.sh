#!/bin/bash
# Submit Spark jobs for weather data analytics

# Configuration
SPARK_MASTER=${SPARK_MASTER:-yarn}
INPUT_PATH=${1:-/user/hadoop/weather/processed}
OUTPUT_BASE=${2:-/user/hadoop/weather/results}

# Check if Spark is available
if [ -z "$SPARK_HOME" ]; then
    echo "Error: SPARK_HOME not set"
    exit 1
fi

echo "=== Submitting Spark Jobs ==="
echo "Spark Master: $SPARK_MASTER"
echo "Input path: $INPUT_PATH"
echo "Output base: $OUTPUT_BASE"
echo ""

# Job 1: Batch Analytics
echo "Job 1: Batch Analytics"
ANALYTICS_OUTPUT="$OUTPUT_BASE/analytics"

spark-submit \
  --master $SPARK_MASTER \
  --deploy-mode cluster \
  --num-executors 4 \
  --executor-memory 4g \
  --executor-cores 2 \
  --driver-memory 2g \
  src/spark/batch_analytics.py \
  --input $INPUT_PATH \
  --output $ANALYTICS_OUTPUT \
  --format parquet \
  --cache

if [ $? -eq 0 ]; then
    echo "✓ Batch analytics job completed"
else
    echo "✗ Batch analytics job failed"
fi

echo ""

# Job 2: Weather Prediction (ML)
echo "Job 2: Weather Prediction Model Training"
MODEL_OUTPUT="$OUTPUT_BASE/models"

spark-submit \
  --master $SPARK_MASTER \
  --deploy-mode cluster \
  --num-executors 4 \
  --executor-memory 4g \
  --packages org.apache.spark:spark-mllib_2.12:3.5.0 \
  src/ml/weather_prediction.py \
  --input $INPUT_PATH \
  --output $MODEL_OUTPUT \
  --format parquet \
  --model all

if [ $? -eq 0 ]; then
    echo "✓ ML model training completed"
else
    echo "✗ ML model training failed"
fi

echo ""

# Job 3: Anomaly Detection
echo "Job 3: Anomaly Detection"
ANOMALY_OUTPUT="$OUTPUT_BASE/anomalies"

spark-submit \
  --master $SPARK_MASTER \
  --deploy-mode cluster \
  --num-executors 4 \
  --executor-memory 4g \
  --packages org.apache.spark:spark-mllib_2.12:3.5.0 \
  src/ml/anomaly_detection.py \
  --input $INPUT_PATH \
  --output $ANOMALY_OUTPUT \
  --format parquet \
  --method all

if [ $? -eq 0 ]; then
    echo "✓ Anomaly detection completed"
else
    echo "✗ Anomaly detection failed"
fi

echo ""
echo "=== Spark Jobs Complete ==="

