import logging
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, DateType, StringType, DoubleType, IntegerType

def extract(spark, csv_path):
    schema = StructType([
        StructField('date', DateType(), True),
        StructField('symbol', StringType(), True),
        StructField('company_name', StringType(), True),
        StructField('open_price', DoubleType(), True),
        StructField('close_price', DoubleType(), True),
        StructField('high_price', DoubleType(), True),
        StructField('low_price', DoubleType(), True),
        StructField('volume', IntegerType(), True)
    ])
    try:
        df = spark.read.csv(csv_path, header=True, schema=schema)
        logging.info(f'Extracted {df.count()} rows from CSV.')
        df.show()  # Debug: Show extracted data
        return df
    except Exception as e:
        logging.error(f'Failed to extract data from {csv_path}: {str(e)}')
        raise