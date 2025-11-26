"""
Additional Spark Data Analysis Functions
Helper functions for advanced data analysis.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg, min as spark_min, max as spark_max
from pyspark.sql.window import Window


def correlation_matrix(df, numeric_columns):
    """Calculate correlation matrix for numeric columns."""
    correlations = {}
    
    for i, col1 in enumerate(numeric_columns):
        for col2 in numeric_columns[i+1:]:
            corr = df.stat.corr(col1, col2)
            correlations[f"{col1}_{col2}"] = corr
    
    return correlations


def seasonal_patterns(df, date_column='date', value_column='temperature_c'):
    """Analyze seasonal patterns in data."""
    if 'month' not in df.columns and date_column in df.columns:
        from pyspark.sql.functions import month
        df = df.withColumn('month', month(col(date_column)))
    
    if 'month' in df.columns:
        seasonal = df.groupBy('month').agg(
            avg(value_column).alias(f'avg_{value_column}'),
            spark_min(value_column).alias(f'min_{value_column}'),
            spark_max(value_column).alias(f'max_{value_column}')
        ).orderBy('month')
        
        return seasonal
    
    return None


def moving_average(df, value_column, window_days=7, order_by='date'):
    """Calculate moving average."""
    window = Window.orderBy(order_by).rowsBetween(-window_days, 0)
    
    df_with_ma = df.withColumn(
        f"{value_column}_ma_{window_days}",
        avg(value_column).over(window)
    )
    
    return df_with_ma

