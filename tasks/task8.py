"""10 найпопулярніших тайтлів у кожному жанрі (за кількістю голосів)."""
import pyspark.sql.functions as F
from pyspark.sql import Window

from etl.io import read_data, write_data
from etl.schemas import BASICS, RATINGS


def run(spark):
    titles = (read_data(spark, "title.basics.tsv.gz", BASICS)
              .where((F.col("isAdult") == 0)
                     & (F.col("titleType") != "tvEpisode"))
              .withColumn("genre", F.explode(F.split("genres", ","))))
    ratings = read_data(spark, "title.ratings.tsv.gz", RATINGS)
    by_genre = (Window.partitionBy("genre")
                .orderBy(F.desc("numVotes"), F.desc("averageRating")))
    result = (titles.join(ratings, "tconst")
              .withColumn("rank", F.row_number().over(by_genre))
              .where(F.col("rank") <= 10)
              .select("genre", "rank", F.col("primaryTitle").alias("title"),
                      "titleType", "averageRating", "numVotes")
              .orderBy("genre", "rank"))
    result.show(12, truncate=35)
    write_data(result, "task8_top10_by_genre", single=True)
    return result
