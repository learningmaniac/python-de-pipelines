import pandas as pd
import requests as req
import logging as log
import dotenv
import os
import snowflake.connector
import time
from snowflake.connector.pandas_tools import write_pandas

dotenv.load_dotenv()

log.basicConfig(
    level=log.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        log.FileHandler("api_pipeline.log"), 
        log.StreamHandler()
    ]
)

def extract_from_api(url: str, max_retries: int = 3) -> pd.DataFrame:
    # call the API, convert to dataframe
    try:
        log.info(f"Extracting data from API: {url}")
        i = 1
        while i < max_retries + 1:
            
            try:# Retry up to max_retries times
                response = req.get(url)
            except req.exceptions.RequestException as e:
                log.warning(f"Connection error on attempt {i} of {max_retries}: {e}")
                if i == max_retries:
                    log.critical("All retries exhausted. Pipeline shutting down.")
                    raise
                time.sleep(2 ** i)
                i += 1
                continue
              
            
            if response.status_code == 200:
                log.info(f"API request succeeded on try {i}.")
                break
            else:
                log.warning(f"API request try {i} failed with status code {response.status_code}. Retrying in {2 ** i} seconds...")
                time.sleep(2 ** i)  # Exponential backoff
                i += 1
                
        if response.status_code != 200:
            log.error(f"API request failed: {response.status_code}")
            raise Exception(f"API error: {response.json()}")
        
        data = response.json()
        df = pd.DataFrame.from_records(data)
        return df
    except Exception as e:
        log.error(f"Error occurred while extracting data from API: {url}")
        log.error(f"Error message: {str(e)}")
        raise

def transform(df: pd.DataFrame) -> pd.DataFrame:
    # keep only these columns:
    # country name, population, region, area
    try:
        log.info("Transforming data...")
        df = df[["name", "population", "region", "area"]].copy()
        df["Common_Name"] = df["name"].apply(lambda x: x.get("common"))
        return df
    except Exception as e:
        log.error("Error occurred while transforming data.")
        log.error(f"Error message: {str(e)}")
        raise

def connect_to_snowflake():
    try:
        log.info("Connecting to Snowflake...")
        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),   
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema=os.getenv("SNOWFLAKE_SCHEMA")
        )
        log.info("Connected to Snowflake successfully.")
        return conn
    except Exception as e:
        log.error("Error occurred while connecting to Snowflake.")
        log.error(f"Error message: {str(e)}")
        raise
    

def load_to_snowflake(conn, df, table_name):
    # same as before
    try:
        log.info(f"Loading data to Snowflake table: {table_name}")
        write_pandas(conn, df, table_name,overwrite=True,auto_create_table=True,database=os.getenv("SNOWFLAKE_DATABASE"),schema='PYTHON_TRANSFORMED')
        log.info(f"Data loaded successfully to Snowflake table: {table_name}")
    except Exception as e:
        log.error(f"Error occurred while loading data to Snowflake table: {table_name}")
        log.error(f"Error message: {str(e)}")
        raise

def main():
    conn = None
    try:
        url = "https://restcountries.com/v3.1/all?fields=name,population,region,area,currencies,capital"
        df = extract_from_api(url)
        df = transform(df)
        conn = connect_to_snowflake()
        load_to_snowflake(conn, df, "countries")
    except Exception as e:
        log.error(f"Error occurred in the main function: {str(e)}")
    finally:
        if conn:
            conn.close()
            log.info("Snowflake connection closed.")

if __name__ == "__main__":
    main()

