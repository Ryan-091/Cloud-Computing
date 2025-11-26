#!/usr/bin/env python3
"""
MapReduce Job for Temperature Statistics
Calculates min, max, mean temperature using Hadoop Streaming API.
"""

import sys
from collections import defaultdict
import statistics


def mapper():
    """Map function: extracts temperature from each record."""
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        # Skip header
        if 'temperature' in line.lower() and 'c' in line.lower():
            continue
        
        try:
            # Parse CSV line (simple parser, assumes comma-separated)
            parts = line.split(',')
            
            # Find temperature column (index may vary)
            # Common formats: "Temperature (C)" or "temperature_c"
            temp_value = None
            
            for i, part in enumerate(parts):
                part = part.strip().strip('"')
                try:
                    temp = float(part)
                    # Heuristic: temperature is usually between -50 and 60
                    if -50 <= temp <= 60:
                        # Check if previous column name suggests this is temperature
                        if i > 0:
                            prev_col = parts[i-1].lower()
                            if 'temp' in prev_col or (i > 0 and parts[max(0,i-2)].lower().find('temp') >= 0):
                                temp_value = temp
                                break
                except ValueError:
                    continue
            
            # Alternative: if we have structured data, try common indices
            if temp_value is None and len(parts) >= 4:
                try:
                    # Try common positions for temperature
                    for idx in [3, 4, 5]:
                        if idx < len(parts):
                            temp_value = float(parts[idx].strip().strip('"'))
                            if -50 <= temp_value <= 60:
                                break
                except (ValueError, IndexError):
                    pass
            
            if temp_value is not None:
                # Emit (key, value) where key is a category and value is temperature
                # Using 'global' as key for overall statistics
                print(f"temperature\t{temp_value}")
        
        except Exception as e:
            # Skip malformed lines
            continue


def reducer():
    """Reduce function: calculates statistics for temperatures."""
    temperatures = []
    current_key = None
    
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        
        try:
            key, value = line.split('\t', 1)
            temp = float(value)
            
            if current_key is None:
                current_key = key
            
            if key == current_key:
                temperatures.append(temp)
            else:
                # Process previous key
                if temperatures:
                    print_statistics(current_key, temperatures)
                temperatures = [temp]
                current_key = key
        
        except Exception as e:
            continue
    
    # Process last key
    if temperatures:
        print_statistics(current_key, temperatures)


def print_statistics(key, temperatures):
    """Print statistics for a list of temperatures."""
    if not temperatures:
        return
    
    min_temp = min(temperatures)
    max_temp = max(temperatures)
    mean_temp = statistics.mean(temperatures)
    median_temp = statistics.median(temperatures)
    count = len(temperatures)
    
    print(f"{key}\t{min_temp:.2f}\t{max_temp:.2f}\t{mean_temp:.2f}\t{median_temp:.2f}\t{count}")


def main():
    """Main function: determines if running as mapper or reducer."""
    if len(sys.argv) > 1 and sys.argv[1] == '--mapper':
        mapper()
    elif len(sys.argv) > 1 and sys.argv[1] == '--reducer':
        reducer()
    else:
        # Default: assume mapper if reading from stdin
        mapper()


if __name__ == '__main__':
    main()

