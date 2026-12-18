"""Назви тайтлів, доступні українською мовою (регіон UA)."""
import pyspark.sql.functions as F

from etl.io import read_data, write_data
from etl.schemas import AKAS


def run(spark):
    akas = read_data(spark, "title.akas.tsv.gz", AKAS)
    akas.printSchema()
    result = (akas
              .where(F.col("region") == "UA")
              .select("titleId", F.col("title").alias("title_in_ukrainian")))
    result.show(10, truncate=False)
    write_data(result, "task1_ukrainian_titles", single=True)
    return result
