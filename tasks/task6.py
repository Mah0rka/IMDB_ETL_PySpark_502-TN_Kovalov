"""Кількість епізодів у ТВ-серіалах, топ-50 за кількістю епізодів."""
import pyspark.sql.functions as F
from pyspark.sql import Window

from etl.io import original_titles, read_data, write_data
from etl.schemas import EPISODE


def run(spark):
    episodes = read_data(spark, "title.episode.tsv.gz", EPISODE)
    series = Window.partitionBy("parentTconst")
    counted = (episodes
               .withColumn("episodes", F.count("tconst").over(series))
               .withColumn("rn", F.row_number()
                           .over(series.orderBy("tconst")))
               .where(F.col("rn") == 1))
    titles = original_titles(spark)
    result = (counted
              .join(titles, counted["parentTconst"] == titles["titleId"])
              .select(F.col("title").alias("series_title"), "episodes")
              .orderBy(F.desc("episodes"))
              .limit(50))
    result.show(10, truncate=False)
    write_data(result, "task6_top50_series", single=True)
    return result
