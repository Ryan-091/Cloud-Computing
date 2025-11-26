"""
MongoDB Client Module
Handles connections and operations with MongoDB Atlas.
"""

import os
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ConfigurationError
from datetime import datetime
import json


class MongoDBClient:
    """MongoDB client for storing weather analytics results."""
    
    def __init__(self, connection_string=None, database_name="weather_analytics"):
        """
        Initialize MongoDB client.
        
        Args:
            connection_string: MongoDB connection string
            database_name: Name of the database to use
        """
        if connection_string is None:
            connection_string = os.getenv(
                'MONGODB_CONNECTION_STRING',
                'mongodb+srv://Cloud:cloud09@cluster0.rgpbs3r.mongodb.net/?appName=Cluster0'
            )
        
        self.connection_string = connection_string
        self.database_name = database_name
        self.client = None
        self.db = None
        
        try:
            self.client = MongoClient(connection_string, serverSelectionTimeoutMS=5000)
            # Test connection
            self.client.admin.command('ping')
            self.db = self.client[database_name]
            print(f"[OK] Connected to MongoDB: {database_name}")
        except ConnectionFailure as e:
            print(f"[ERROR] MongoDB connection failed: {e}")
            raise
        except ConfigurationError as e:
            print(f"[ERROR] MongoDB configuration error: {e}")
            raise
    
    def insert_analytics_results(self, collection_name, results):
        """
        Insert analytics results into MongoDB collection.
        
        Args:
            collection_name: Name of the collection
            results: Dictionary or list of results to insert
        """
        collection = self.db[collection_name]
        
        # Add metadata
        if isinstance(results, dict):
            results['_metadata'] = {
                'inserted_at': datetime.utcnow(),
                'source': 'weather_pipeline'
            }
            result = collection.insert_one(results)
            return result.inserted_id
        elif isinstance(results, list):
            # Add metadata to each document
            for doc in results:
                if isinstance(doc, dict):
                    doc['_metadata'] = {
                        'inserted_at': datetime.utcnow(),
                        'source': 'weather_pipeline'
                    }
            result = collection.insert_many(results)
            return result.inserted_ids
        else:
            raise ValueError("Results must be a dictionary or list of dictionaries")
    
    def insert_dataframe_results(self, collection_name, df, batch_size=1000):
        """
        Insert Spark DataFrame results into MongoDB.
        
        Args:
            collection_name: Name of the collection
            df: PySpark DataFrame
            batch_size: Number of records to insert per batch
        """
        collection = self.db[collection_name]
        
        # Convert DataFrame to list of dictionaries
        records = df.toPandas().to_dict('records')
        
        # Add metadata to each record
        for record in records:
            record['_metadata'] = {
                'inserted_at': datetime.utcnow(),
                'source': 'weather_pipeline'
            }
        
        # Insert in batches
        inserted_count = 0
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            collection.insert_many(batch)
            inserted_count += len(batch)
        
        print(f"[OK] Inserted {inserted_count} records into {collection_name}")
        return inserted_count
    
    def upsert_statistics(self, collection_name, stats_type, statistics):
        """
        Upsert statistics (replace if exists, insert if not).
        
        Args:
            collection_name: Name of the collection
            stats_type: Type of statistics (e.g., 'temperature', 'humidity')
            statistics: Dictionary of statistics
        """
        collection = self.db[collection_name]
        
        document = {
            'statistics_type': stats_type,
            'statistics': statistics,
            '_metadata': {
                'updated_at': datetime.utcnow(),
                'source': 'weather_pipeline'
            }
        }
        
        result = collection.update_one(
            {'statistics_type': stats_type},
            {'$set': document},
            upsert=True
        )
        
        print(f"[OK] Upserted {stats_type} statistics")
        return result.upserted_id or result.matched_count
    
    def save_model_metadata(self, model_name, model_type, metrics, model_path):
        """
        Save ML model metadata to MongoDB.
        
        Args:
            model_name: Name of the model
            model_type: Type of model (e.g., 'regression', 'classification')
            metrics: Model performance metrics
            model_path: Path where model is stored
        """
        collection = self.db['ml_models']
        
        document = {
            'model_name': model_name,
            'model_type': model_type,
            'metrics': metrics,
            'model_path': model_path,
            '_metadata': {
                'created_at': datetime.utcnow(),
                'updated_at': datetime.utcnow(),
                'source': 'weather_pipeline'
            }
        }
        
        result = collection.update_one(
            {'model_name': model_name},
            {'$set': document},
            upsert=True
        )
        
        print(f"[OK] Saved metadata for model: {model_name}")
        return result.upserted_id or result.matched_count
    
    def save_anomaly_results(self, anomaly_type, anomalies_df):
        """
        Save anomaly detection results.
        
        Args:
            anomaly_type: Type of anomaly (e.g., 'statistical', 'clustering')
            anomalies_df: DataFrame containing anomaly records
        """
        collection = self.db['anomalies']
        
        # Convert to list of records
        records = anomalies_df.toPandas().to_dict('records')
        
        # Add anomaly type and metadata
        for record in records:
            record['anomaly_type'] = anomaly_type
            record['_metadata'] = {
                'detected_at': datetime.utcnow(),
                'source': 'weather_pipeline'
            }
        
        if records:
            collection.insert_many(records)
            print(f"[OK] Saved {len(records)} {anomaly_type} anomalies")
            return len(records)
        
        return 0
    
    def create_indexes(self, collection_name, indexes):
        """
        Create indexes on collections for better query performance.
        
        Args:
            collection_name: Name of the collection
            indexes: List of (field, direction) tuples or list of index specifications
        """
        collection = self.db[collection_name]
        
        for index in indexes:
            if isinstance(index, tuple):
                collection.create_index([index])
            elif isinstance(index, dict):
                collection.create_index(list(index.items()))
        
        print(f"[OK] Created indexes on {collection_name}")
    
    def query_results(self, collection_name, query=None, limit=None):
        """
        Query results from MongoDB.
        
        Args:
            collection_name: Name of the collection
            query: MongoDB query dictionary
            limit: Maximum number of results to return
        """
        collection = self.db[collection_name]
        
        cursor = collection.find(query or {})
        
        if limit:
            cursor = cursor.limit(limit)
        
        return list(cursor)
    
    def close(self):
        """Close MongoDB connection."""
        if self.client:
            self.client.close()
            print("[OK] MongoDB connection closed")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def get_mongodb_client(connection_string=None, database_name="weather_analytics"):
    """Factory function to get MongoDB client."""
    return MongoDBClient(connection_string, database_name)

