# MongoDB Integration Guide

## Overview

The weather data pipeline integrates with MongoDB Atlas to store:
- Processed weather data
- Analytics summaries and statistics
- ML model metadata and performance metrics
- Anomaly detection results

## Connection Configuration

### Default Connection

The pipeline is pre-configured with your MongoDB Atlas connection:
```
mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0
```

### Environment Variable

You can also set the connection string via environment variable:
```bash
export MONGODB_CONNECTION_STRING="mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0"
```

### Configuration File

Edit `config/application.properties`:
```properties
mongodb.connection.string=mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0
mongodb.database.name=weather_analytics
```

## Database Structure

### Database: `weather_analytics`

#### Collections:

1. **weather_data**
   - Full processed weather records
   - Schema matches processed DataFrame columns
   - Metadata: `_metadata.inserted_at`, `_metadata.source`

2. **weather_statistics**
   - Summary statistics by type
   - Document structure:
     ```json
     {
       "statistics_type": "temperature",
       "statistics": {
         "min": -10.5,
         "max": 35.2,
         "mean": 15.8,
         "count": 96453
       },
       "_metadata": {
         "updated_at": "2024-01-15T10:30:00Z",
         "source": "weather_pipeline"
       }
     }
     ```

3. **ml_models**
   - ML model metadata and performance
   - Document structure:
     ```json
     {
       "model_name": "temperature_model",
       "model_type": "regression",
       "metrics": {
         "rmse": 2.34,
         "mae": 1.87,
         "r2": 0.92
       },
       "model_path": "/results/models/temperature_model",
       "_metadata": {
         "created_at": "2024-01-15T10:30:00Z",
         "updated_at": "2024-01-15T10:30:00Z"
       }
     }
     ```

4. **anomalies**
   - Anomaly detection results
   - Includes anomaly type and detection metadata

## Usage Examples

### Export Data to MongoDB

```python
from src.database.mongodb_client import MongoDBClient

# Connect to MongoDB
mongodb = MongoDBClient(
    connection_string="mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0",
    database_name="weather_analytics"
)

# Insert analytics results
results = {
    "temperature_mean": 15.8,
    "humidity_mean": 0.65,
    "record_count": 96453
}
mongodb.insert_analytics_results("weather_statistics", results)

# Query results
stats = mongodb.query_results("weather_statistics", 
                             query={"statistics_type": "temperature"})
```

### Using with Spark

```bash
# Export DataFrame to MongoDB
spark-submit src/database/mongodb_exporter.py \
  --input data/processed \
  --collection weather_data \
  --format parquet \
  --connection-string "mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0"
```

### Querying MongoDB

```python
from pymongo import MongoClient

client = MongoClient("mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0")
db = client.weather_analytics

# Query statistics
temp_stats = db.weather_statistics.find_one({"statistics_type": "temperature"})
print(f"Mean temperature: {temp_stats['statistics']['mean']}°C")

# Query recent data
recent_weather = db.weather_data.find().sort("_metadata.inserted_at", -1).limit(10)
for record in recent_weather:
    print(record)
```

## Automatic Export

The pipeline automatically exports to MongoDB when using:

1. **Batch Analytics**: Use `--mongodb` flag
   ```bash
   spark-submit src/spark/batch_analytics.py \
     --input data/processed \
     --output results/analytics \
     --mongodb "mongodb+srv://..."
   ```

2. **ML Training**: Use `--mongodb` flag
   ```bash
   spark-submit src/ml/weather_prediction.py \
     --input data/processed \
     --output results/models \
     --mongodb "mongodb+srv://..."
   ```

3. **Full Pipeline**: Automatically exports all results
   ```bash
   python scripts/run_full_pipeline.py \
     --input data/weather.csv \
     --mongodb "mongodb+srv://..."
   ```

## Performance Tips

1. **Batch Inserts**: Data is automatically inserted in batches (default: 1000 records)
2. **Indexes**: Create indexes on frequently queried fields:
   ```python
   mongodb.create_indexes("weather_data", [
       ("date", 1),
       ("temperature_c", 1),
       ("_metadata.inserted_at", -1)
   ])
   ```

3. **Selective Export**: Only export summaries for large datasets to avoid storage costs

## Troubleshooting

### Connection Issues

**Error**: `ConnectionFailure` or `ServerSelectionTimeoutError`
- Check MongoDB Atlas network access (whitelist your IP)
- Verify connection string format
- Test connection with MongoDB Compass

**Error**: `Authentication failed`
- Verify username and password in connection string
- Check database user permissions in Atlas

### Performance Issues

- Use batch inserts for large datasets
- Create indexes on query fields
- Consider exporting only summaries for very large datasets
- Use `--mode summary` for statistics only

## Security Notes

⚠️ **Important**: The connection string includes credentials. In production:
- Store credentials in environment variables
- Use MongoDB Atlas IP whitelisting
- Enable MongoDB Atlas encryption at rest
- Use IAM authentication if available

