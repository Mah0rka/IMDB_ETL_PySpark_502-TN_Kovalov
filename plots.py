"""Графіки за результатами ETL (pandas + matplotlib), зберігаються в docs/."""
import glob

import matplotlib.pyplot as plt
import pandas as pd


def load(task):
    """Читає всі part-файли результату Spark в один DataFrame."""
    files = glob.glob(f"imdb-results/{task}/part-*.csv")
    return pd.concat(pd.read_csv(f, sep="\t", escapechar="\\") for f in files)


def barh(ax, labels, values, title, xlabel, color="#4c72b0"):
    ax.barh(labels[::-1], values[::-1], color=color)
    ax.set(title=title, xlabel=xlabel)


fig, ax = plt.subplots(2, 2, figsize=(15, 11), layout="constrained")
born = load("task2_born_19th_century")["birthYear"] // 10 * 10
born.value_counts().sort_index().plot.bar(ax=ax[0, 0], rot=0)
ax[0, 0].set(title="Народжені у XIX ст.", xlabel="Десятиліття", ylabel="Людей")
movies = load("task3_long_movies")
ax[0, 1].hist(movies["duration_in_minutes"].clip(upper=300), bins=36)
ax[0, 1].set(title="Фільми довші за 2 години", xlabel="Хвилин (300+ разом)")
adult = load("task5_adult_by_region").head(15)
barh(ax[1, 0], adult["region"], adult["adult_titles"],
     "«Дорослі» тайтли: топ-15 регіонів", "Тайтлів")
series = load("task6_top50_series").head(15)
barh(ax[1, 1], series["series_title"], series["episodes"],
     "Серіали з найбільшою кількістю епізодів", "Епізодів")
fig.savefig("docs/results_tasks_2_3_5_6.png", dpi=120, bbox_inches="tight")
fig, ax = plt.subplots(1, 2, figsize=(17, 9), layout="constrained")
for axis, (key, by) in zip(ax, [("decade", "десятиліття"), ("genre", "жанру")]):
    top = load(f"task{7 if key == 'decade' else 8}_top10_by_{key}")
    top = top.query("rank == 1").sort_values("numVotes", ascending=False)
    barh(axis, top[key].astype(str) + ": " + top["title"].str[:28],
         top["numVotes"] / 1e6, f"Найпопулярніший тайтл кожного {by}",
         "Голосів, млн", color="#55a868")
fig.savefig("docs/results_tasks_7_8.png", dpi=120, bbox_inches="tight")
