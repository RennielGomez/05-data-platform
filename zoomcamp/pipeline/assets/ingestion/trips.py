"""@bruin
name: ingestion.trips

type: python

image: python:3.11

requirements: requirements.txt

connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: VendorID
    type: integer
    description: "A code indicating the TPEP provider that provided the record"
  - name: tpep_pickup_datetime
    type: timestamp
    description: "The date and time when the meter was engaged"
    primary_key: true
  - name: tpep_dropoff_datetime
    type: timestamp
    description: "The date and time when the meter was disengaged"
    primary_key: true
  - name: passenger_count
    type: integer
    description: "The number of passengers in the vehicle"
  - name: trip_distance
    type: float
    description: "The elapsed trip distance in miles"
  - name: pickup_longitude
    type: float
    description: "Longitude coordinate of pickup location"
    primary_key: true
  - name: pickup_latitude
    type: float
    description: "Latitude coordinate of pickup location"
    primary_key: true
  - name: RatecodeID
    type: integer
    description: "The final rate code in effect at the end of the trip"
  - name: store_and_fwd_flag
    type: string
    description: "Whether trip data was stored prior to sending to vendor"
  - name: dropoff_longitude
    type: float
    description: "Longitude coordinate of dropoff location"
  - name: dropoff_latitude
    type: float
    description: "Latitude coordinate of dropoff location"
  - name: payment_type
    type: integer
    description: "A numeric code signifying how the passenger paid for the trip"
  - name: fare_amount
    type: float
    description: "The time-and-distance fare calculated by the meter"
    primary_key: true
  - name: extra
    type: float
    description: "Miscellaneous extras and surcharges"
  - name: mta_tax
    type: float
    description: "0.50 MTA tax"
  - name: tip_amount
    type: float
    description: "Tip amount automatically included with credit card payments"
  - name: tolls_amount
    type: float
    description: "Total amount of all tolls paid in trip"
  - name: total_amount
    type: float
    description: "The total amount charged to the passenger"
  - name: extracted_at
    type: timestamp
    description: "Timestamp when the record was extracted"

@bruin"""

import os
import json
import pandas as pd
from datetime import datetime
from dateutil.relativedelta import relativedelta
import requests


def fetch_parquet_from_url(url: str) -> pd.DataFrame:
    """
    Fetch a parquet file from a URL and return as DataFrame.
    
    Args:
        url: Full URL to the parquet file
        
    Returns:
        DataFrame if successful, None if failed
    """
    try:
        df = pd.read_parquet(url)
        return df
    except requests.exceptions.RequestException as e:
        print(f"Network error fetching {url}: {e}")
        return None
    except Exception as e:
        print(f"Error fetching {url}: {e}")
        return None


def get_month_range(start_date: datetime, end_date: datetime) -> list:
    """
    Generate list of (year, month) tuples for the date range.
    
    Args:
        start_date: Start date
        end_date: End date
        
    Returns:
        List of (year, month) tuples
    """
    current = start_date.replace(day=1)
    months = []
    
    while current <= end_date:
        months.append((current.year, current.month))
        current += relativedelta(months=1)
    
    return months


def materialize():
    """
    Fetch NYC Taxi trip data from the TLC public endpoint.
    
    Retrieves raw parquet files for specified taxi types and date range.
    No cleaning or deduplication is applied here; that happens in the staging layer.
    
    Uses Bruin runtime context:
    - BRUIN_START_DATE / BRUIN_END_DATE: Date range YYYY-MM-DD format
    - BRUIN_VAR_TAXI_TYPES: JSON array of taxi types (e.g., ["yellow", "green"])
    
    Returns:
        DataFrame: Combined trips data from all specified sources
        
    Data Source:
        URL: https://d37ci6vzurychx.cloudfront.net/trip-data/
        Files: <taxi_type>_tripdata_<YYYY>-<MM>.parquet
    """
    
    # Get Bruin runtime context
    start_date_str = os.getenv("BRUIN_START_DATE", "2022-01-01")
    end_date_str = os.getenv("BRUIN_END_DATE", "2022-12-31")
    taxi_types_str = os.getenv("BRUIN_VAR_TAXI_TYPES", '["yellow"]')
    
    # Parse dates
    start_date = datetime.strptime(start_date_str, "%Y-%m-%d")
    end_date = datetime.strptime(end_date_str, "%Y-%m-%d")
    
    # Parse taxi types (comes as JSON string from Bruin variable)
    try:
        taxi_types = json.loads(taxi_types_str)
        if not isinstance(taxi_types, list):
            taxi_types = ["yellow"]
    except (json.JSONDecodeError, TypeError):
        print(f"Warning: Could not parse taxi_types variable, using default ['yellow']")
        taxi_types = ["yellow"]
    
    print(f"Starting NYC Taxi trips ingestion")
    print(f"  Taxi types: {taxi_types}")
    print(f"  Date range: {start_date_str} to {end_date_str}")
    
    # TLC data endpoint
    base_url = "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    
    all_dfs = []
    months = get_month_range(start_date, end_date)
    total_files = len(months) * len(taxi_types)
    fetched_count = 0
    skipped_count = 0
    extraction_time = datetime.now()
    
    # Fetch data for each taxi type and month
    for taxi_type in taxi_types:
        for year, month in months:
            # Construct the parquet filename
            filename = f"{taxi_type}_tripdata_{year:04d}-{month:02d}.parquet"
            url = base_url + filename
            
            print(f"  Fetching {filename}...", end=" ", flush=True)
            
            df = fetch_parquet_from_url(url)
            if df is not None and len(df) > 0:
                # Add extraction timestamp for lineage/debugging
                df["extracted_at"] = extraction_time
                print(f"OK ({len(df)} rows)")
                all_dfs.append(df)
                fetched_count += 1
            else:
                print(f"SKIP (skipped)")
                skipped_count += 1
    
    # Combine all dataframes
    if all_dfs:
        combined_df = pd.concat(all_dfs, ignore_index=True)
        print(f"\nIngestion complete:")
        print(f"  Files fetched: {fetched_count}/{total_files}")
        print(f"  Total rows: {len(combined_df)}")
        return combined_df
    else:
        print(f"\nNo data fetched - returning empty DataFrame")
        return pd.DataFrame()


# Automatically call materialize when this module is executed
if __name__ == "__main__":
    result = materialize()
