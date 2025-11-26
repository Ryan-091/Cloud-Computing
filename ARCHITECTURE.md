# Architecture Overview

## System Architecture

The weather data pipeline follows a distributed data processing architecture:

```
┌─────────────────┐
│  Data Sources   │
│  (Kaggle/NOAA)  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ Cloud Storage   │
│ (S3/HDFS/GCS)   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Data Ingestion │
│     Module      │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ Preprocessing   │
│   (Spark)       │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   Analytics     │
│  ┌───────────┐  │
│  │ MapReduce │  │
│  └───────────┘  │
│  ┌───────────┐  │
│  │   Spark   │  │
│  └───────────┘  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   ML Models     │
│  (Spark MLlib)  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│    Results      │
│ (Storage/DB)    │
└─────────────────┘
```

## Components

### 1. Data Ingestion (`src/ingestion/`)
- **Purpose**: Load data from various sources (local, HDFS, S3, GCS)
- **Technology**: Spark SQL
- **Features**:
  - Multi-format support (CSV, Parquet, JSON)
  - Schema validation
  - Distributed loading

### 2. Data Preprocessing (`src/preprocessing/`)
- **Purpose**: Clean and transform raw weather data
- **Technology**: Spark DataFrames
- **Operations**:
  - Missing value handling
  - Data type conversion
  - Deduplication
  - Feature engineering
  - Data validation

### 3. Batch Analytics

#### MapReduce (`src/mapreduce/`)
- **Purpose**: Statistical analysis using Hadoop MapReduce
- **Jobs**:
  - Temperature statistics (min, max, mean, median)
  - Humidity analysis by ranges
- **Technology**: Hadoop Streaming API (Python)

#### Spark Analytics (`src/spark/`)
- **Purpose**: Fast in-memory analytics
- **Capabilities**:
  - Basic statistics
  - Temporal analysis (monthly/yearly trends)
  - Weather condition analysis
  - Correlation analysis
  - Extreme weather event detection
- **Technology**: Spark SQL, Spark DataFrames

### 4. Machine Learning (`src/ml/`)
- **Purpose**: Predictive analytics and anomaly detection
- **Models**:
  - Temperature prediction (Regression)
  - Precipitation classification
  - Anomaly detection (Statistical + Clustering)
- **Technology**: Spark MLlib

## Data Flow

1. **Raw Data** → Downloaded/generated weather CSV files
2. **Ingestion** → Loaded into Spark DataFrames
3. **Preprocessing** → Cleaned and transformed data saved as Parquet
4. **Analytics** → Multiple processing engines:
   - MapReduce for batch statistics
   - Spark for interactive queries
5. **ML Processing** → Feature engineering and model training
6. **Results** → Saved to storage in various formats

## Storage Layers

### Input Storage
- Local file system
- HDFS (Hadoop Distributed File System)
- AWS S3
- Google Cloud Storage (GCS)
- Azure Blob Storage

### Output Storage
- Parquet files (columnar, compressed)
- CSV (for compatibility)
- JSON (for APIs)

### Partitioning Strategy
- Partitioned by `year` and `month` for efficient querying
- Enables partition pruning in queries

## Processing Paradigms

### Batch Processing
- **MapReduce**: For large-scale statistical computations
- **Spark Batch**: For interactive analytics and complex transformations

### Real-time Processing (Future)
- Spark Streaming
- Structured Streaming

## Scalability

The pipeline is designed to scale horizontally:

- **Data Partitioning**: Automatic partitioning across cluster nodes
- **Parallel Processing**: MapReduce and Spark distribute work across executors
- **Lazy Evaluation**: Spark optimizes execution plans
- **Adaptive Query Execution**: Spark 3.0+ optimizes at runtime

## Performance Optimizations

1. **Caching**: Frequently accessed DataFrames cached in memory
2. **Broadcast Joins**: Small tables broadcast to all nodes
3. **Columnar Storage**: Parquet format for efficient reads
4. **Compression**: Snappy compression for Parquet files
5. **Partition Pruning**: Query only relevant partitions

## Deployment Options

### Local Development
- Single-node Hadoop/Spark
- Useful for testing and development

### Cloud Deployment
- **AWS**: EMR (Elastic MapReduce)
- **Google Cloud**: Dataproc
- **Azure**: HDInsight

### Hybrid
- Local development, cloud execution
- Development on laptop, run on cloud cluster

## Monitoring and Logging

- Spark UI: `http://master-node:4040`
- Hadoop ResourceManager: `http://master-node:8088`
- Application logs stored in:
  - Local: `logs/`
  - HDFS: `/spark-logs/`
  - Cloud: S3/GCS bucket logs

## Future Enhancements

- Real-time streaming analytics
- Advanced ML models (Deep Learning)
- Dashboard visualization
- Automated model retraining
- Data quality monitoring
- Cost optimization recommendations

