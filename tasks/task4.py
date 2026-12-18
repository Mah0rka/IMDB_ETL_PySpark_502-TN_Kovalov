"""Актори й актриси, назви тайтлів і персонажі, яких вони зіграли."""
import pyspark.sql.functions as F

from etl.io import original_titles, read_data, write_data
from etl.schemas import NAMES, PRINCIPALS


def run(spark):
    actors = (read_data(spark, "title.principals.tsv.gz", PRINCIPALS)
              .where(F.col("category").isin("actor", "actress"))
              .where(F.col("characters").isNotNull()))
    names = read_data(spark, "name.basics.tsv.gz", NAMES)
    titles = original_titles(spark)
    # ["Neo","Thomas Anderson"] -> Neo, Thomas Anderson
    character = F.regexp_replace(
        F.regexp_replace("characters", r'^\["|"\]$', ""), r'","', ", ")
    result = (actors
              .join(names, "nconst")
              .join(titles, actors["tconst"] == titles["titleId"])
              .select(F.col("primaryName").alias("actor_name"),
                      F.col("title").alias("title"),
                      character.alias("character")))
    result.show(10, truncate=35)
    write_data(result, "task4_actors_characters")
    return result
