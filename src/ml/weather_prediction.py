"""
Weather Prediction using Spark MLlib
Trains ML models to predict weather parameters (temperature, precipitation, etc.)
"""

import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    VectorAssembler, StringIndexer, OneHotEncoder, StandardScaler
)
from pyspark.ml.regression import RandomForestRegressor, LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


def create_spark_session(app_name="WeatherPrediction"):
    """Create Spark session with MLlib support."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def prepare_features(df, target_column='temperature_c'):
    """Prepare feature vectors for ML models."""
    print(f"Preparing features for target: {target_column}")
    
    # Identify feature columns (numeric columns excluding target)
    numeric_features = []
    categorical_features = []
    
    for col_name in df.columns:
        if col_name == target_column or col_name in ['date', 'timestamp', 'daily_summary']:
            continue
        
        # Check if column is numeric
        if df.schema[col_name].dataType.simpleString() in ['double', 'int', 'float']:
            if col_name not in ['year', 'month', 'day', 'hour']:  # Skip date components as raw numbers
                numeric_features.append(col_name)
        elif df.schema[col_name].dataType.simpleString() == 'string':
            if col_name in ['summary', 'precip_type', 'weather_category', 'wind_direction']:
                categorical_features.append(col_name)
    
    print(f"  Numeric features: {numeric_features}")
    print(f"  Categorical features: {categorical_features}")
    
    # Remove null values
    df_clean = df.select([target_column] + numeric_features + categorical_features).dropna()
    
    # Build feature preparation pipeline
    stages = []
    
    # Index categorical features
    indexed_features = {}
    for cat_col in categorical_features:
        indexer = StringIndexer(inputCol=cat_col, outputCol=f"{cat_col}_indexed")
        indexed_features[cat_col] = f"{cat_col}_indexed"
        stages.append(indexer)
    
    # Assemble features
    feature_cols = numeric_features + list(indexed_features.values())
    
    if not feature_cols:
        raise ValueError("No features found for model training")
    
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    stages.append(assembler)
    
    # Scale features
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features",
                           withStd=True, withMean=True)
    stages.append(scaler)
    
    pipeline = Pipeline(stages=stages)
    model = pipeline.fit(df_clean)
    df_features = model.transform(df_clean)
    
    # Select final columns
    df_final = df_features.select("scaled_features", target_column).withColumnRenamed(
        "scaled_features", "features"
    )
    
    print(f"✓ Feature preparation complete. Records: {df_final.count():,}")
    return df_final, model


def train_temperature_prediction_model(df, train_ratio=0.8):
    """Train a regression model to predict temperature."""
    print("\n" + "=" * 60)
    print("TRAINING TEMPERATURE PREDICTION MODEL")
    print("=" * 60)
    
    # Prepare features
    df_features, feature_model = prepare_features(df, target_column='temperature_c')
    
    # Split data
    train_df, test_df = df_features.randomSplit([train_ratio, 1 - train_ratio], seed=42)
    print(f"\nTraining samples: {train_df.count():,}")
    print(f"Test samples: {test_df.count():,}")
    
    # Train Random Forest Regressor
    print("\nTraining Random Forest Regressor...")
    rf = RandomForestRegressor(
        featuresCol="features",
        labelCol="temperature_c",
        numTrees=100,
        maxDepth=10,
        seed=42
    )
    
    model = rf.fit(train_df)
    
    # Make predictions
    predictions = model.transform(test_df)
    
    # Evaluate model
    evaluator = RegressionEvaluator(
        labelCol="temperature_c",
        predictionCol="prediction",
        metricName="rmse"
    )
    
    rmse = evaluator.evaluate(predictions)
    mae = evaluator.setMetricName("mae").evaluate(predictions)
    r2 = evaluator.setMetricName("r2").evaluate(predictions)
    
    print("\nModel Performance:")
    print(f"  RMSE: {rmse:.2f}°C")
    print(f"  MAE: {mae:.2f}°C")
    print(f"  R²: {r2:.4f}")
    
    # Show sample predictions
    print("\nSample Predictions:")
    predictions.select("temperature_c", "prediction").show(10, truncate=False)
    
    return model, feature_model, {"rmse": rmse, "mae": mae, "r2": r2}


def train_precipitation_classification_model(df, train_ratio=0.8):
    """Train a classification model to predict precipitation type."""
    print("\n" + "=" * 60)
    print("TRAINING PRECIPITATION CLASSIFICATION MODEL")
    print("=" * 60)
    
    # Filter out records without precipitation type
    df_precip = df.filter(col("precip_type").isNotNull())
    
    if df_precip.count() < 100:
        print("Not enough precipitation data for classification. Skipping...")
        return None, None, None
    
    # Prepare features (use temperature as target for now, but we'll predict precip_type)
    print("Note: Using simplified features for precipitation prediction")
    
    # Select relevant columns
    feature_cols = ['temperature_c', 'humidity', 'pressure_millibars', 
                   'wind_speed_kmh', 'visibility_km']
    available_cols = [c for c in feature_cols if c in df_precip.columns]
    
    if 'precip_type' not in df_precip.columns:
        print("precip_type column not found. Skipping precipitation model...")
        return None, None, None
    
    # Index precipitation type
    indexer = StringIndexer(inputCol="precip_type", outputCol="precip_type_indexed")
    df_indexed = indexer.fit(df_precip).transform(df_precip)
    
    # Assemble features
    assembler = VectorAssembler(inputCols=available_cols, outputCol="features")
    df_features = assembler.transform(df_indexed)
    
    # Select final columns
    df_final = df_features.select("features", "precip_type_indexed").withColumnRenamed(
        "precip_type_indexed", "label"
    ).dropna()
    
    # Split data
    train_df, test_df = df_final.randomSplit([train_ratio, 1 - train_ratio], seed=42)
    
    # Train classifier
    print("\nTraining Random Forest Classifier...")
    rf_classifier = RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        numTrees=50,
        maxDepth=8,
        seed=42
    )
    
    model = rf_classifier.fit(train_df)
    predictions = model.transform(test_df)
    
    # Evaluate
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="accuracy"
    )
    
    accuracy = evaluator.evaluate(predictions)
    f1 = evaluator.setMetricName("f1").evaluate(predictions)
    
    print(f"\nModel Performance:")
    print(f"  Accuracy: {accuracy:.4f}")
    print(f"  F1 Score: {f1:.4f}")
    
    return model, None, {"accuracy": accuracy, "f1": f1}


def save_model(model, feature_pipeline, output_path, model_type="temperature", 
               metrics=None, mongodb_connection=None):
    """Save trained model to storage and optionally metadata to MongoDB."""
    print(f"\nSaving {model_type} model to: {output_path}")
    
    try:
        model_path = f"{output_path}/{model_type}_model"
        model.write().overwrite().save(model_path)
        if feature_pipeline:
            feature_pipeline.write().overwrite().save(f"{output_path}/{model_type}_features")
        print("✓ Model saved successfully")
        
        # Save model metadata to MongoDB if connection provided
        if mongodb_connection and metrics:
            try:
                from src.database.mongodb_client import MongoDBClient
                mongodb = MongoDBClient(mongodb_connection, "weather_analytics")
                mongodb.save_model_metadata(
                    f"{model_type}_model",
                    "regression" if model_type == "temperature" else "classification",
                    metrics,
                    model_path
                )
                mongodb.close()
                print("✓ Model metadata saved to MongoDB")
            except Exception as e:
                print(f"Warning: Could not save model metadata to MongoDB: {e}")
    except Exception as e:
        print(f"Error saving model: {e}")


def main():
    parser = argparse.ArgumentParser(description='Train weather prediction models')
    parser.add_argument('--input', type=str, required=True,
                       help='Input processed data path')
    parser.add_argument('--output', type=str, required=True,
                       help='Output path for saved models')
    parser.add_argument('--format', type=str, default='parquet',
                       choices=['parquet', 'csv'],
                       help='Input file format')
    parser.add_argument('--model', type=str, default='all',
                       choices=['temperature', 'precipitation', 'all'],
                       help='Model type to train')
    parser.add_argument('--train-ratio', type=float, default=0.8,
                       help='Training data ratio')
    parser.add_argument('--mongodb', type=str, default=None,
                       help='MongoDB connection string (optional)')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        from pyspark.sql.functions import col
        
        # Load data
        print(f"Loading data from: {args.input}")
        if args.format == 'parquet':
            df = spark.read.parquet(args.input)
        else:
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(args.input)
        
        print(f"✓ Loaded {df.count():,} records")
        
        # Train models
        if args.model in ['temperature', 'all']:
            if 'temperature_c' in df.columns:
                temp_model, feature_model, metrics = train_temperature_prediction_model(
                    df, args.train_ratio
                )
                if temp_model:
                    save_model(temp_model, feature_model, args.output, "temperature", 
                              metrics, args.mongodb)
            else:
                print("temperature_c column not found. Skipping temperature model...")
        
        if args.model in ['precipitation', 'all']:
            precip_model, _, metrics = train_precipitation_classification_model(
                df, args.train_ratio
            )
            if precip_model:
                save_model(precip_model, None, args.output, "precipitation",
                          metrics, args.mongodb)
        
        print("\n" + "=" * 60)
        print("MODEL TRAINING COMPLETE")
        print("=" * 60)
        
    except Exception as e:
        print(f"Error in model training: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

