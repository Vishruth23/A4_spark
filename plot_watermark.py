import re
import pandas as pd
import matplotlib.pyplot as plt
from io import StringIO
import datetime

# --- Configuration ---
LOG_FILE_PATH = "spark_watermark_log.txt" 
# Assuming you saved the provided log output into this file

def parse_spark_log(log_data):
    """
    Parses the Spark log lines to extract Batch ID, Watermark, and Processing Time.
    """
    data = []
    # Regex to capture the required fields from the [WM-KAFKA] lines
    # It captures: batch number, watermark timestamp, processing time, input rows
    pattern = re.compile(
        r"\[WM-KAFKA\] batch=(\d+) watermark=(\S+) processing_time=(\S+) input_rows=(\d+)"
    )
    
    for line in log_data.splitlines():
        match = pattern.search(line)
        if match:
            batch_id = int(match.group(1))
            watermark_str = match.group(2)
            processing_time_str = match.group(3)
            input_rows = int(match.group(4))
            
            # Convert timestamps
            # Watermark is relative to 1970-01-01, but the time part matters
            # Processing time is the actual clock time when the batch finished
            
            # Watermark time part (HH:MM:SS.mmm)
            watermark_time = datetime.datetime.strptime(watermark_str.split('T')[1].replace('Z', ''), '%H:%M:%S.%f').time()
            
            data.append({
                "batch_id": batch_id,
                "watermark_ts": watermark_str,
                "watermark_time": watermark_time,
                "processing_time": processing_time_str,
                "input_rows": input_rows
            })
            
    return pd.DataFrame(data)

def plot_watermark(df):
    """
    Generates and displays the plot of Watermark vs. Processing Time.
    """
    
    # 1. Prepare time values for plotting
    
    # Use the absolute processing time (T_proc) for the X-axis
    df['processing_dt'] = pd.to_datetime(df['processing_time'])
    
    # Since the watermark time is epoch-relative (1970-01-01T00:00:XX.XXX), 
    # we'll plot the seconds elapsed since the start of the stream's logical clock (00:00:00.000)
    # Convert watermark string to datetime object
    df['watermark_dt'] = pd.to_datetime(df['watermark_ts'])
    
    # Calculate seconds from the start of the logical clock (1970-01-01T00:00:00.000Z)
    epoch_start = pd.to_datetime('1970-01-01T00:00:00.000Z')
    df['watermark_seconds'] = (df['watermark_dt'] - epoch_start).dt.total_seconds()
    
    # Calculate time elapsed since the *first* batch finished processing for a better X-axis scale
    start_time = df['processing_dt'].min()
    df['elapsed_processing_seconds'] = (df['processing_dt'] - start_time).dt.total_seconds()


    # 2. Plotting
    plt.figure(figsize=(12, 6))
    
    # Watermark vs. Elapsed Real Time
    plt.plot(
        df['elapsed_processing_seconds'], 
        df['watermark_seconds'], 
        marker='o', 
        linestyle='-', 
        markersize=4,
        color='mediumblue'
    )
    
    # Add labels and title
    plt.title('PySpark Structured Streaming Watermark Progression')
    plt.xlabel(f'Real Time Elapsed since {start_time.strftime("%H:%M:%S")} (seconds)')
    plt.ylabel('Event Time Watermark (Seconds from 1970-01-01T00:00:00Z)')
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.tight_layout()
    plt.show()
    
    # 3. Optional: Plot Input Rows
    plt.figure(figsize=(12, 3))
    plt.bar(df['elapsed_processing_seconds'], df['input_rows'], color='darkorange')
    plt.title('Input Rows Processed Per Batch')
    plt.xlabel(f'Real Time Elapsed since {start_time.strftime("%H:%M:%S")} (seconds)')
    plt.ylabel('Input Rows')
    plt.grid(axis='y', linestyle='--', alpha=0.6)
    plt.tight_layout()
    plt.show()


if __name__ == "__main__":
    try:
        with open(LOG_FILE_PATH, 'r') as f:
            log_data = f.read()
            
        df_parsed = parse_spark_log(log_data)
        
        if not df_parsed.empty:
            print(f"Successfully parsed {len(df_parsed)} batch records.")
            plot_watermark(df_parsed)
        else:
            print("No watermark data found in the log file.")
            
    except FileNotFoundError:
        print(f"Error: Log file not found at {LOG_FILE_PATH}. Please save your log output there.")
    except Exception as e:
        print(f"An unexpected error occurred during processing: {e}")