# ETL-конвеєр для даних IMDB на PySpark

Лабораторна робота № 4 з дисципліни «Методи та засоби інженерії даних та знань».
Виконав: Ковальов Владислав, група 502-ТН, НУ «Полтавська політехніка імені Юрія Кондратюка».

## Що робить проєкт

Конвеєр читає відкриті набори даних [IMDB](https://datasets.imdbws.com/) (`.tsv.gz`),
трансформує їх у Spark SQL / DataFrame API і записує результати у TSV:

- **Extract** - `etl/io.py: read_data()` читає TSV зі схемою, `\N` перетворює на `null`
  і один раз зберігає копію в Parquet (`imdb-stage/`), щоб наступні завдання читали дані паралельно;
- **Transform** - модулі `tasks/task1.py ... task8.py` (фільтри, join, агрегації, віконні функції);
- **Load** - `etl/io.py: write_data()` записує результат у `imdb-results/<завдання>/`.

| № | Завдання | Файли IMDB |
|---|----------|------------|
| 1 | Назви, доступні українською (регіон UA) | title.akas |
| 2 | Люди, народжені у 1801-1900 роках | name.basics |
| 3 | Фільми, довші за 2 години | title.basics, title.akas |
| 4 | Актори/актриси, тайтли і персонажі | title.principals, name.basics, title.akas |
| 5 | Кількість «дорослих» тайтлів за регіонами, топ-100 | title.basics, title.akas |
| 6 | Кількість епізодів у серіалах, топ-50 | title.episode, title.akas |
| 7 | 10 найпопулярніших тайтлів кожного десятиліття | title.basics, title.ratings |
| 8 | 10 найпопулярніших тайтлів у кожному жанрі | title.basics, title.ratings |

Популярність у завданнях 7 і 8 - це кількість голосів (`numVotes`), середній рейтинг використовується
лише для впорядкування при однаковій кількості голосів.

## Структура

```
etl/            сесія Spark, схеми, read_data / write_data
tasks/          task1.py ... task8.py, кожен має run(spark)
main.py         запуск конвеєра: усі завдання або вибрані за номерами
demo.py         перевірка Spark на тестовому DataFrame
plots.py        графіки за результатами (docs/)
conf/           налаштування логів Spark
imdb-data/      сирі файли IMDB (не в git)
imdb-results/   результати (не в git)
```

## Запуск

1. Завантажити 7 файлів `*.tsv.gz` з https://datasets.imdbws.com/ у теку `imdb-data/`.
2. Spark запускається в Docker з офіційним образом Apache Spark 4.3 (на Windows не потрібні winutils):

```bash
docker compose run --rm spark demo.py        # тест Spark
docker compose run --rm spark main.py        # усі завдання
docker compose run --rm spark main.py 1 7    # лише завдання 1 і 7
```

Без Docker (Linux / macOS, Java 17+): `pip install -r requirements.txt`, потім `python main.py`.

3. Графіки: `python plots.py` (потрібні pandas і matplotlib).

## Гілки

- `main` - стабільна версія;
- `develop` - інтеграційна гілка;
- `feature/*` - окремі частини роботи, зливаються в `develop` через pull request,
  а `develop` у `main` - після завершення всіх завдань.

## Результати

![Завдання 2, 3, 5, 6](docs/results_tasks_2_3_5_6.png)

![Завдання 7, 8](docs/results_tasks_7_8.png)
