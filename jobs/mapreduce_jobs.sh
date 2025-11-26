#!/bin/bash
# Submit MapReduce jobs for weather data analysis

# Configuration
HADOOP_STREAMING_JAR=$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar
INPUT_PATH=${1:-/user/hadoop/weather/processed}
OUTPUT_BASE=${2:-/user/hadoop/weather/results}

# Check if Hadoop is available
if [ -z "$HADOOP_HOME" ]; then
    echo "Error: HADOOP_HOME not set"
    exit 1
fi

echo "=== Submitting MapReduce Jobs ==="
echo "Input path: $INPUT_PATH"
echo "Output base: $OUTPUT_BASE"
echo ""

# Job 1: Temperature Statistics
echo "Job 1: Temperature Statistics"
TEMP_OUTPUT="$OUTPUT_BASE/temperature_stats"

hadoop jar $HADOOP_STREAMING_JAR \
  -mapper "python3 src/mapreduce/temperature_stats.py --mapper" \
  -reducer "python3 src/mapreduce/temperature_stats.py --reducer" \
  -input $INPUT_PATH \
  -output $TEMP_OUTPUT \
  -file src/mapreduce/temperature_stats.py

if [ $? -eq 0 ]; then
    echo "✓ Temperature statistics job completed"
    echo "Results:"
    hdfs dfs -cat $TEMP_OUTPUT/part-00000
else
    echo "✗ Temperature statistics job failed"
fi

echo ""

# Job 2: Humidity Analysis
echo "Job 2: Humidity Analysis"
HUMIDITY_OUTPUT="$OUTPUT_BASE/humidity_analysis"

hadoop jar $HADOOP_STREAMING_JAR \
  -mapper "python3 src/mapreduce/humidity_analysis.py" \
  -reducer "python3 src/mapreduce/humidity_analysis.py --reducer" \
  -input $INPUT_PATH \
  -output $HUMIDITY_OUTPUT \
  -file src/mapreduce/humidity_analysis.py

if [ $? -eq 0 ]; then
    echo "✓ Humidity analysis job completed"
    echo "Results:"
    hdfs dfs -cat $HUMIDITY_OUTPUT/part-00000
else
    echo "✗ Humidity analysis job failed"
fi

echo ""
echo "=== MapReduce Jobs Complete ==="

