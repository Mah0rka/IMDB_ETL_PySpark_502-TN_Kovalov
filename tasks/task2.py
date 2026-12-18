"""Люди, які народилися у XIX столітті (1801-1900 роки)."""
import pyspark.sql.functions as F

from etl.io import read_data, write_data
from etl.schemas import NAMES


def run(spark):
    names = read_data(spark, "name.basics.tsv.gz", NAMES)
    result = (names
              .where(F.col("birthYear").between(1801, 1900))
              .select("primaryName", "birthYear", "deathYear",
                      "primaryProfession")
              .orderBy("birthYear", "primaryName"))
    result.show(10, truncate=35)
    write_data(result, "task2_born_19th_century", single=True)
    return result
