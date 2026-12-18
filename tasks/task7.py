"""10 найпопулярніших тайтлів кожного десятиліття (за кількістю голосів)."""
import pyspark.sql.functions as F
from pyspark.sql import Window

from etl.io import read_data, write_data
from etl.schemas import BASICS, RATINGS


def run(spark):
    titles = (read_data(spark, "title.basics.tsv.gz", BASICS)
              .where((F.col("isAdult") == 0)
                     & (F.col("titleType") != "tvEpisode"))
              .where(F.col("startYear").isNotNull()))
    ratings = read_data(spark, "title.ratings.tsv.gz", RATINGS)
    decade = (F.floor(F.col("startYear") / 10) * 10).cast("int")
    by_decade = (Window.partitionBy("decade")
                 .orderBy(F.desc("numVotes"), F.desc("averageRating")))
    result = (titles.join(ratings, "tconst")
              .withColumn("decade", decade)
              .withColumn("rank", F.row_number().over(by_decade))
              .where(F.col("rank") <= 10)
              .select("decade", "rank", F.col("primaryTitle").alias("title"),
                      "titleType", "averageRating", "numVotes")
              .orderBy(F.desc("decade"), "rank"))
    result.show(12, truncate=35)
    write_data(result, "task7_top10_by_decade", single=True)
    return result
