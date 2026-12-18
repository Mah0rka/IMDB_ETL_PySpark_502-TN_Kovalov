"""Перевірка Spark: тестовий DataFrame з трьох рядків."""
from etl.session import get_spark

spark = get_spark("demo")
df = spark.createDataFrame(
    [("tt0111161", "The Shawshank Redemption", 1994, 9.3),
     ("tt0068646", "The Godfather", 1972, 9.2),
     ("tt0468569", "The Dark Knight", 2008, 9.0)],
    ["tconst", "title", "startYear", "averageRating"])
df.printSchema()
df.show(truncate=False)
print("Spark", spark.version, "| рядків:", df.count())
spark.stop()
