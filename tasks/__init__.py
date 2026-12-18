"""Завдання 1-8: кожен модуль taskN.py має функцію run(spark)."""
import importlib
import pkgutil

TASKS = {int(m.name[4:]): importlib.import_module(f"tasks.{m.name}")
         for m in pkgutil.iter_modules(__path__)
         if m.name.startswith("task")}
