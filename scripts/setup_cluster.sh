#!/bin/bash
# Setup script for Hadoop and Spark cluster (local or cloud)

set -e

echo "=== Weather Data Pipeline - Cluster Setup ==="

# Check if running on cloud or local
if [ "$1" == "local" ]; then
    echo "Setting up local Hadoop/Spark cluster..."
    
    # Start Hadoop services
    if command -v start-dfs.sh &> /dev/null; then
        echo "Starting HDFS..."
        start-dfs.sh
        echo "Starting YARN..."
        start-yarn.sh
    else
        echo "Warning: Hadoop not found in PATH"
    fi
    
    # Start Spark
    if [ -n "$SPARK_HOME" ]; then
        echo "Starting Spark Master..."
        $SPARK_HOME/sbin/start-master.sh
        echo "Starting Spark Workers..."
        $SPARK_HOME/sbin/start-slaves.sh
    else
        echo "Warning: SPARK_HOME not set"
    fi
    
    echo "✓ Local cluster setup complete"
    
elif [ "$1" == "aws-emr" ]; then
    echo "AWS EMR cluster setup instructions:"
    echo "1. Create EMR cluster using AWS Console or CLI"
    echo "2. Use the following configuration:"
    echo "   - Release: EMR 6.15.0"
    echo "   - Applications: Hadoop, Spark, Hive"
    echo "   - Instance type: m5.xlarge (3 instances minimum)"
    echo "3. SSH into master node after cluster is created"
    echo "4. Upload your scripts and data"
    
elif [ "$1" == "gcp-dataproc" ]; then
    echo "Google Cloud Dataproc setup instructions:"
    echo "1. Create Dataproc cluster:"
    echo "   gcloud dataproc clusters create weather-pipeline \\"
    echo "     --region=us-central1 --num-workers=2"
    echo "2. SSH into master node"
    echo "3. Upload your scripts and data"
    
else
    echo "Usage: $0 [local|aws-emr|gcp-dataproc]"
    exit 1
fi

echo ""
echo "Next steps:"
echo "1. Download weather data: python scripts/download_weather_data.py"
echo "2. Upload to storage: bash scripts/upload_to_hdfs.sh data/weather.csv"
echo "3. Run preprocessing: spark-submit src/preprocessing/data_preprocessing.py"

