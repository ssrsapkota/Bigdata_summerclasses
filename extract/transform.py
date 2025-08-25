import logging
from pyspark.sql.functions import col, when, row_number
from pyspark.sql.window import Window

def transform(df):
    try:
        df = df.withColumn(
            'daily_return',
            when(col('open_price') != 0, ((col('close_price') - col('open_price')) / col('open_price')) * 100)
        ).withColumn(
            'price_range',
            col('high_price') - col('low_price')
        )
        # Filter out invalid rows
        df = df.filter(
            (col('volume') > 0) &
            col('open_price').isNotNull() &
            col('close_price').isNotNull() &
            col('high_price').isNotNull() &
            col('low_price').isNotNull()
        )
        # Remove duplicates, keep latest date per symbol
        window_spec = Window.partitionBy('symbol').orderBy(col('date').desc())
        df = df.withColumn('row_num', row_number().over(window_spec)).filter(col('row_num') == 1).drop('row_num')
        logging.info(f'Transformed data: {df.count()} rows after filtering and deduplication.')
        df.show()  # Debug: Show transformed data
        return df
    except Exception as e:
        logging.error(f'Failed to transform data: {str(e)}')
        raise