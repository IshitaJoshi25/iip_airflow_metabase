"""Logging helper.

Inside Airflow, records propagate to Airflow's task-log handler, so they show up
in the UI under each task's "Logs" tab. Outside Airflow (scripts, tests) a simple
console handler is attached.
"""
from __future__ import annotations

import logging
import os

_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(f"iip.{name}")
    root = logging.getLogger()
    if not root.handlers and not logging.getLogger("iip").handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(_FORMAT))
        base = logging.getLogger("iip")
        base.addHandler(handler)
        base.setLevel(os.getenv("IIP_LOG_LEVEL", "INFO"))
    return logger
