"""
MapReduce Utilities for Weather Data Processing
Common utilities for MapReduce jobs.
"""

import csv
import sys
from io import StringIO


def parse_csv_line(line):
    """Parse a CSV line, handling quoted fields."""
    try:
        reader = csv.reader(StringIO(line))
        return next(reader)
    except Exception:
        # Fallback to simple split if CSV parsing fails
        return line.split(',')


def find_column_index(header, column_name):
    """Find index of a column in header row."""
    header_lower = [h.lower().strip() for h in header]
    column_lower = column_name.lower()
    
    for i, col in enumerate(header_lower):
        if column_lower in col:
            return i
    
    return None


def extract_numeric_value(parts, column_index, min_val=None, max_val=None):
    """Extract numeric value from CSV parts at given index."""
    if column_index is None or column_index >= len(parts):
        return None
    
    try:
        value_str = parts[column_index].strip().strip('"')
        value = float(value_str)
        
        # Validate range if provided
        if min_val is not None and value < min_val:
            return None
        if max_val is not None and value > max_val:
            return None
        
        return value
    except (ValueError, IndexError):
        return None


def is_header_line(line):
    """Check if line is a header line."""
    header_keywords = ['temperature', 'humidity', 'pressure', 'date', 'summary']
    line_lower = line.lower()
    return any(keyword in line_lower for keyword in header_keywords)

