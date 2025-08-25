import logging
import psycopg2
from pyspark.sql import SparkSession
from extract import extract
from transform import transform
from load import aggregate, load

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

# PostgreSQL connection properties
POSTGRES_URL = 'jdbc:postgresql://localhost:5432/nepse_db'
POSTGRES_PROPERTIES = {
    'user': 'postgres',  # Set via environment variable or .env for security
    'password': 'postgres',  # Set via environment variable or .env for security
    'driver': 'org.postgresql.Driver'
}
CSV_PATH = '/home/ssrs/etl/stock_data.csv'  # Consider using a relative path
JAR_PATH = '/home/ssrs/Downloads/postgresql-42.7.7.jar'  # Consider using a relative path

def setup_postgres():
    try:
        # Connect to PostgreSQL server (default 'postgres' database)
        conn = psycopg2.connect(
            dbname='postgres',
            user=POSTGRES_PROPERTIES['user'],
            password=POSTGRES_PROPERTIES['password'],
            host='localhost',
            port='5432'
        )
        conn.autocommit = True
        cursor = conn.cursor()
        
        # Create nepse_db if it doesn't exist
        cursor.execute("SELECT 1 FROM pg_database WHERE datname = 'nepse_db';")
        if not cursor.fetchone():
            cursor.execute("CREATE DATABASE nepse_db;")
            logging.info("Created database: nepse_db")
        else:
            logging.info("Database nepse_db already exists")
        
        # Connect to nepse_db
        conn.close()
        conn = psycopg2.connect(
            dbname='nepse_db',
            user=POSTGRES_PROPERTIES['user'],
            password=POSTGRES_PROPERTIES['password'],
            host='localhost',
            port='5432'
        )
        cursor = conn.cursor()
        
        # Create stocks table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS stocks (
                date DATE,
                symbol VARCHAR(10),
                company_name VARCHAR(100),
                open_price DOUBLE PRECISION,
                close_price DOUBLE PRECISION,
                high_price DOUBLE PRECISION,
                low_price DOUBLE PRECISION,
                volume BIGINT,
                daily_return DOUBLE PRECISION,
                price_range DOUBLE PRECISION
            );
        """)
        
        # Create stock_summary table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS stock_summary (
                symbol VARCHAR(10),
                avg_daily_return DOUBLE PRECISION
            );
        """)
        
        conn.commit()
        logging.info("Created tables: stocks, stock_summary")
    except Exception as e:
        logging.error(f"Failed to set up PostgreSQL: {str(e)}")
        raise
    finally:
        cursor.close()
        conn.close()

def main():
    try:
        # Set up PostgreSQL database and tables
        setup_postgres()
        
        # Initialize SparkSession
        spark = SparkSession.builder \
            .appName('NEPSE_ETL') \
            .config('spark.jars', JAR_PATH) \
            .getOrCreate()
        
        # ETL process
        df = extract(spark, CSV_PATH)
        df_transformed = transform(df)
        summary_df = aggregate(df_transformed)
        load(df_transformed, summary_df, POSTGRES_URL, POSTGRES_PROPERTIES)
        
        logging.info('ETL job completed successfully.')
    except Exception as e:
        logging.error(f'ETL job failed: {str(e)}')
        raise
    finally:
        spark.stop()

if __name__ == '__main__':
    main()