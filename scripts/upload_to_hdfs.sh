#!/bin/bash
# Upload weather data to HDFS

# Check if file path is provided
if [ -z "$1" ]; then
    echo "Usage: $0 <local_file_path> [hdfs_destination]"
    echo "Example: $0 data/weather.csv /user/hadoop/weather/data/weather.csv"
    exit 1
fi

LOCAL_FILE=$1
HDFS_DEST=${2:-/user/hadoop/weather/data/$(basename $LOCAL_FILE)}

# Check if local file exists
if [ ! -f "$LOCAL_FILE" ]; then
    echo "Error: Local file $LOCAL_FILE does not exist"
    exit 1
fi

# Check if HDFS is accessible
if ! command -v hdfs &> /dev/null; then
    echo "Error: HDFS command not found. Is Hadoop installed and in PATH?"
    exit 1
fi

echo "Uploading $LOCAL_FILE to HDFS: $HDFS_DEST"

# Create HDFS directory if it doesn't exist
HDFS_DIR=$(dirname $HDFS_DEST)
hdfs dfs -mkdir -p $HDFS_DIR

# Upload file
hdfs dfs -put -f $LOCAL_FILE $HDFS_DEST

if [ $? -eq 0 ]; then
    echo "✓ Successfully uploaded to HDFS"
    echo "Verifying upload..."
    hdfs dfs -ls -h $HDFS_DEST
else
    echo "✗ Upload failed"
    exit 1
fi

