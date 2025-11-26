#!/usr/bin/env python3
"""
MapReduce Job for Humidity Analysis
Groups humidity values by ranges and calculates statistics.
"""

import sys
from collections import defaultdict
import statistics


def get_humidity_range(humidity_value):
    """Categorize humidity into ranges."""
    if humidity_value < 0.3:
        return "low"
    elif humidity_value < 0.6:
        return "medium"
    elif humidity_value < 0.8:
        return "high"
    else:
        return "very_high"


def mapper():
    """Map function: extracts humidity and categorizes it."""
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        # Skip header
        if 'humidity' in line.lower():
            continue
        
        try:
            parts = line.split(',')
            humidity_value = None
            
            # Find humidity column
            for i, part in enumerate(parts):
                part = part.strip().strip('"')
                try:
                    hum = float(part)
                    # Humidity is usually between 0 and 1 (or 0-100)
                    if 0 <= hum <= 1:
                        # Check if previous column suggests humidity
                        if i > 0:
                            prev_col = parts[i-1].lower()
                            if 'humidity' in prev_col:
                                humidity_value = hum
                                break
                    elif 0 <= hum <= 100:
                        # Convert percentage to decimal
                        humidity_value = hum / 100.0
                        break
                except ValueError:
                    continue
            
            # Alternative: try common index
            if humidity_value is None and len(parts) >= 6:
                try:
                    hum = float(parts[5].strip().strip('"'))
                    if 0 <= hum <= 1:
                        humidity_value = hum
                    elif 0 <= hum <= 100:
                        humidity_value = hum / 100.0
                except (ValueError, IndexError):
                    pass
            
            if humidity_value is not None:
                range_key = get_humidity_range(humidity_value)
                print(f"{range_key}\t{humidity_value}")
        
        except Exception as e:
            continue


def reducer():
    """Reduce function: calculates statistics by humidity range."""
    humidity_by_range = defaultdict(list)
    
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        try:
            range_key, value = line.split('\t', 1)
            humidity = float(value)
            humidity_by_range[range_key].append(humidity)
        except Exception as e:
            continue
    
    # Print statistics for each range
    for range_key in sorted(humidity_by_range.keys()):
        values = humidity_by_range[range_key]
        if values:
            mean_hum = statistics.mean(values)
            median_hum = statistics.median(values)
            min_hum = min(values)
            max_hum = max(values)
            count = len(values)
            
            print(f"{range_key}\t{count}\t{min_hum:.3f}\t{max_hum:.3f}\t{mean_hum:.3f}\t{median_hum:.3f}")


def main():
    if len(sys.argv) > 1 and sys.argv[1] == '--reducer':
        reducer()
    else:
        mapper()


if __name__ == '__main__':
    main()

