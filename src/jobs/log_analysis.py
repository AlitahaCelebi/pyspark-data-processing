"""
PySpark Log Analysis Job
Analyzes web server logs at scale
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, sum as spark_sum,
    to_timestamp, hour, dayofweek,
    regexp_extract, when
)
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class LogAnalyzer:
    """Analyzes web server logs using PySpark"""

    def __init__(self, app_name="LogAnalysis"):
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .getOrCreate()

        logger.info("Spark session created")

    def create_sample_logs(self):
        """Create sample log data for demonstration"""
        sample_data = [
            ("192.168.1.1", "2024-11-07 10:15:30", "GET", "/api/users", 200, 0.023),
            ("192.168.1.2", "2024-11-07 10:16:45", "POST", "/api/login", 200, 0.145),
            ("192.168.1.3", "2024-11-07 10:17:20", "GET", "/api/products", 200, 0.056),
            ("192.168.1.1", "2024-11-07 10:18:10", "GET", "/api/orders", 404, 0.012),
            ("192.168.1.4", "2024-11-07 10:19:30", "POST", "/api/checkout", 500, 0.234),
        ] * 1000  # Multiply for larger dataset

        columns = ["ip_address", "timestamp", "method", "endpoint", "status_code", "response_time"]

        return self.spark.createDataFrame(sample_data, columns)

    def parse_logs(self, df):
        """
        Parse and enrich log data

        Args:
            df: Input DataFrame with raw logs

        Returns:
            Parsed DataFrame
        """
        logger.info("Parsing logs...")

        # Convert timestamp to datetime
        df = df.withColumn("timestamp", to_timestamp(col("timestamp")))

        # Extract time features
        df = df.withColumn("hour", hour(col("timestamp")))
        df = df.withColumn("day_of_week", dayofweek(col("timestamp")))

        # Categorize status codes
        df = df.withColumn(
            "status_category",
            when(col("status_code") < 300, "Success")
            .when(col("status_code") < 400, "Redirect")
            .when(col("status_code") < 500, "Client Error")
            .otherwise("Server Error")
        )

        return df

    def analyze_traffic(self, df):
        """
        Analyze traffic patterns

        Args:
            df: Parsed log DataFrame

        Returns:
            Analysis results
        """
        logger.info("Analyzing traffic patterns...")

        # Requests per hour
        hourly_traffic = df.groupBy("hour") \
            .agg(count("*").alias("request_count")) \
            .orderBy("hour")

        logger.info("Hourly traffic analysis:")
        hourly_traffic.show()

        # Top endpoints
        top_endpoints = df.groupBy("endpoint") \
            .agg(
                count("*").alias("request_count"),
                avg("response_time").alias("avg_response_time")
            ) \
            .orderBy(col("request_count").desc()) \
            .limit(10)

        logger.info("Top endpoints:")
        top_endpoints.show()

        # Error rate by endpoint
        error_rate = df.groupBy("endpoint") \
            .agg(
                count("*").alias("total_requests"),
                spark_sum(when(col("status_code") >= 400, 1).otherwise(0)).alias("errors")
            ) \
            .withColumn("error_rate", col("errors") / col("total_requests") * 100) \
            .orderBy(col("error_rate").desc())

        logger.info("Error rates by endpoint:")
        error_rate.show()

        return {
            'hourly_traffic': hourly_traffic,
            'top_endpoints': top_endpoints,
            'error_rate': error_rate
        }

    def save_results(self, df, output_path, format="parquet"):
        """
        Save results to file

        Args:
            df: DataFrame to save
            output_path: Output file path
            format: File format (parquet, csv, json)
        """
        logger.info(f"Saving results to {output_path}")

        df.write \
            .mode("overwrite") \
            .format(format) \
            .save(output_path)

        logger.info("Results saved successfully")

    def run(self, input_path=None, output_path="data/output"):
        """
        Run the complete log analysis pipeline

        Args:
            input_path: Path to input logs (None for sample data)
            output_path: Path to save results
        """
        logger.info("="*50)
        logger.info("Starting Log Analysis Job")
        logger.info("="*50)

        # Load data
        if input_path:
            df = self.spark.read.csv(input_path, header=True)
        else:
            df = self.create_sample_logs()

        logger.info(f"Loaded {df.count()} log records")

        # Parse logs
        df_parsed = self.parse_logs(df)

        # Analyze
        results = self.analyze_traffic(df_parsed)

        # Save results
        self.save_results(df_parsed, f"{output_path}/parsed_logs")

        logger.info("="*50)
        logger.info("Log Analysis Completed")
        logger.info("="*50)

    def stop(self):
        """Stop Spark session"""
        self.spark.stop()
        logger.info("Spark session stopped")


if __name__ == "__main__":
    analyzer = LogAnalyzer()

    try:
        analyzer.run()
    finally:
        analyzer.stop()
