"""Створення SparkSession для локального запуску."""
from pyspark.sql import SparkSession


def get_spark(app_name="imdb-etl"):
    """local[*] - Spark використовує всі ядра процесора."""
    spark = (SparkSession.builder
             .master("local[*]")
             .appName(app_name)
             .config("spark.sql.shuffle.partitions", "24")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
