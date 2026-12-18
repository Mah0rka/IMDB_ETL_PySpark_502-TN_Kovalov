"""ETL-конвеєр IMDB. Запуск: main.py [номери завдань], напр. main.py 1 7."""
import sys
import time

from etl.session import get_spark
from tasks import TASKS


def main(args):
    numbers = [int(a) for a in args] or sorted(TASKS)
    spark = get_spark()
    for n in numbers:
        task = TASKS[n]
        print(f"\n=== Завдання {n}. {task.__doc__.strip()}")
        start = time.time()
        task.run(spark)
        print(f"Час виконання: {time.time() - start:.1f} с")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
