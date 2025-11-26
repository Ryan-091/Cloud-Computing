#!/bin/bash
# Upload weather data to AWS S3

# Check if file path is provided
if [ -z "$1" ]; then
    echo "Usage: $0 <local_file_path> <s3_destination>"
    echo "Example: $0 data/weather.csv s3://my-bucket/weather-data/weather.csv"
    exit 1
fi

LOCAL_FILE=$1
S3_DEST=$2

# Check if local file exists
if [ ! -f "$LOCAL_FILE" ]; then
    echo "Error: Local file $LOCAL_FILE does not exist"
    exit 1
fi

# Check if S3 destination is provided
if [ -z "$S3_DEST" ]; then
    echo "Error: S3 destination must be provided"
    echo "Format: s3://bucket-name/path/to/file"
    exit 1
fi

# Check if AWS CLI is installed
if ! command -v aws &> /dev/null; then
    echo "Error: AWS CLI not found. Install with: pip install awscli"
    exit 1
fi

echo "Uploading $LOCAL_FILE to S3: $S3_DEST"

# Upload file
aws s3 cp $LOCAL_FILE $S3_DEST

if [ $? -eq 0 ]; then
    echo "✓ Successfully uploaded to S3"
    echo "Verifying upload..."
    aws s3 ls $(dirname $S3_DEST)/
else
    echo "✗ Upload failed. Check AWS credentials and permissions"
    exit 1
fi

