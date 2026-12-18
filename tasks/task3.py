"""Фільми, які тривають більше 2 годин."""
import pyspark.sql.functions as F

from etl.io import original_titles, read_data, write_data
from etl.schemas import BASICS


def run(spark):
    movies = (read_data(spark, "title.basics.tsv.gz", BASICS)
              .where(F.col("titleType") == "movie")
              .where(F.col("runtimeMinutes") > 120)
              .select("tconst", "runtimeMinutes"))
    titles = original_titles(spark)
    result = (movies
              .join(titles, movies["tconst"] == titles["titleId"])
              .select(F.col("title").alias("title_original"),
                      F.col("runtimeMinutes").alias("duration_in_minutes"))
              .orderBy(F.desc("duration_in_minutes")))
    result.show(10, truncate=45)
    write_data(result, "task3_long_movies", single=True)
    return result
