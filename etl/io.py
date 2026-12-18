"""E і L етапи: читання TSV-файлів IMDB і запис результатів."""
import os

import pyspark.sql.functions as F

from etl.schemas import AKAS

DATA_DIR = "imdb-data"        # сирі файли .tsv.gz з datasets.imdbws.com
STAGE_DIR = "imdb-stage"      # проміжний шар: ті самі дані в Parquet
RESULTS_DIR = "imdb-results"  # результати завдань


def read_data(spark, file_name, schema):
    """Читає TSV IMDB ('\\N' -> null). Перший раз зберігає копію в
    Parquet: .gz не ділиться на частини, а Parquet читається паралельно."""
    stage = os.path.join(STAGE_DIR, file_name.replace(".tsv.gz", ""))
    if not os.path.exists(os.path.join(stage, "_SUCCESS")):
        raw = spark.read.csv(os.path.join(DATA_DIR, file_name),
                             schema=schema, sep="\t", header=True,
                             nullValue="\\N", quote="")
        raw.write.mode("overwrite").parquet(stage)
    return spark.read.parquet(stage)


def write_data(df, task_name, single=False):
    """Записує DataFrame у TSV з заголовком; single - одним файлом."""
    out = os.path.join(RESULTS_DIR, task_name)
    if single:
        df = df.repartition(1)
    df.write.csv(out, header=True, sep="\t", mode="overwrite")
    rows = df.sparkSession.read.csv(out, header=True, sep="\t").count()
    print(f"Записано {rows} рядків у {out}")


def original_titles(spark):
    """Оригінальна назва кожного тайтлу (один рядок на titleId)."""
    return (read_data(spark, "title.akas.tsv.gz", AKAS)
            .where(F.col("isOriginalTitle") == 1)
            .dropDuplicates(["titleId"])
            .select("titleId", "title"))
