import logging
from pyspark.sql.functions import avg

def aggregate(df):
    try:
        summary_df = df.groupBy('symbol').agg(
            avg('daily_return').alias('avg_daily_return')
        )
        logging.info(f'Aggregated summary: {summary_df.count()} symbols.')
        summary_df.show()  # Debug: Show aggregated data
        return summary_df
    except Exception as e:
        logging.error(f'Failed to aggregate data: {str(e)}')
        raise

def load(df, summary_df, postgres_url, postgres_properties):
    try:
        logging.info('Writing transformed data to stocks table')
        df.show()  # Debug: Show transformed data
        df.write.jdbc(
            url=postgres_url,
            table='stocks',
            mode='overwrite',
            properties=postgres_properties
        )
        logging.info('Writing summary data to stock_summary table')
        summary_df.show()  # Debug: Show summary data
        summary_df.write.jdbc(
            url=postgres_url,
            table='stock_summary',
            mode='overwrite',
            properties=postgres_properties
        )
        logging.info('Loaded data into PostgreSQL.')
    except Exception as e:
        logging.error(f'Failed to load data into PostgreSQL: {str(e)}')
        raise