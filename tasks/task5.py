"""Кількість «дорослих» тайтлів за регіонами, топ-100."""
import pyspark.sql.functions as F

from etl.io import read_data, write_data
from etl.schemas import AKAS, BASICS


def run(spark):
    adult = (read_data(spark, "title.basics.tsv.gz", BASICS)
             .where(F.col("isAdult") == 1)
             .select("tconst"))
    akas = (read_data(spark, "title.akas.tsv.gz", AKAS)
            .where(F.col("region").isNotNull()))
    result = (adult
              .join(akas, adult["tconst"] == akas["titleId"])
              .groupBy("region")
              .agg(F.countDistinct("tconst").alias("adult_titles"))
              .orderBy(F.desc("adult_titles"))
              .limit(100))
    result.show(10)
    write_data(result, "task5_adult_by_region", single=True)
    return result
