"""Схеми файлів IMDB - "контракт" даних для read_data."""
import pyspark.sql.types as T

S, I, D = T.StringType(), T.IntegerType(), T.DoubleType()


def schema(*fields):
    """('назва', тип), ... -> StructType; перше поле - ключ (not null)."""
    return T.StructType([T.StructField(name, dtype, i > 0)
                         for i, (name, dtype) in enumerate(fields)])


AKAS = schema(("titleId", S), ("ordering", I), ("title", S),
              ("region", S), ("language", S), ("types", S),
              ("attributes", S), ("isOriginalTitle", I))
BASICS = schema(("tconst", S), ("titleType", S), ("primaryTitle", S),
                ("originalTitle", S), ("isAdult", I), ("startYear", I),
                ("endYear", I), ("runtimeMinutes", I), ("genres", S))
NAMES = schema(("nconst", S), ("primaryName", S), ("birthYear", I),
               ("deathYear", I), ("primaryProfession", S),
               ("knownForTitles", S))
PRINCIPALS = schema(("tconst", S), ("ordering", I), ("nconst", S),
                    ("category", S), ("job", S), ("characters", S))
EPISODE = schema(("tconst", S), ("parentTconst", S),
                 ("seasonNumber", I), ("episodeNumber", I))
RATINGS = schema(("tconst", S), ("averageRating", D), ("numVotes", I))
