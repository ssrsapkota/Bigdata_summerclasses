<<<<<<< HEAD
# Bigdata_summerclasses
=======
# NEPSE ETL Pipeline

This project implements a modular PySpark ETL pipeline to extract, transform, and load NEPSE stock data from a CSV file into a PostgreSQL database.

## Features
- **Extract:** Reads stock data from a CSV file into a Spark DataFrame with correct data types.
- **Transform:** Adds calculated columns, filters invalid data, and deduplicates by keeping the latest date per symbol.
- **Aggregate:** Computes average daily return per symbol.
- **Load:** Writes both detailed and summary data to PostgreSQL tables using JDBC.
- **Database Setup:** Automatically creates the required database and tables if they do not exist.
- **Logging:** Tracks ETL progress and row counts.

## Project Structure
```
extract/
    execute.py      # Main ETL orchestration script
    extract.py      # Extract logic
    transform.py    # Transform logic
    load.py         # Load and aggregate logic
stock_data.csv      # Input data file
postgresql-42.7.7.jar # PostgreSQL JDBC driver
```

## Prerequisites
- Python 3.8+
- Java 8+
- Apache Spark 3.x
- PySpark
- psycopg2
- PostgreSQL server
- PostgreSQL JDBC driver (download from https://jdbc.postgresql.org/)

## Setup
1. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Download the PostgreSQL JDBC driver and place it in your project directory.
3. Update the paths and credentials in `extract/execute.py` as needed:
   - `CSV_PATH` for your CSV file
   - `JAR_PATH` for your JDBC driver
   - `POSTGRES_PROPERTIES` for your database credentials

## Running the ETL Pipeline
Run the main script using Python (recommended for local/small data):
```bash
python3 extract/execute.py
```
Or with Spark submit:
```bash
spark-submit extract/execute.py
```

## Output
- The ETL process will create/overwrite two tables in your PostgreSQL database:
  - `stocks`: Raw and transformed stock data
  - `stock_summary`: Aggregated average daily return per symbol

## Troubleshooting
- Ensure your PostgreSQL server is running and accessible.
- Check the terminal for error messages if tables are not created.
- Make sure the JDBC JAR path is correct in your script.

## License
MIT
>>>>>>> 5c00aa3 (Initial commit - PySpark ETL project)
