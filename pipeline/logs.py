import logging

from prefect import get_run_logger

from pipeline.config import LOG_DIR


class TaskLog:
    """Sends each message to the Prefect logger and to logs/<name>.log."""

    def __init__(self, name):
        self.prefect = get_run_logger()
        self.file = logging.getLogger(f"dp2.{name}")
        if not self.file.handlers:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            handler = logging.FileHandler(LOG_DIR / f"{name}.log")
            handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
            self.file.addHandler(handler)
            self.file.setLevel(logging.INFO)
            self.file.propagate = False

    def info(self, msg):
        self.prefect.info(msg)
        self.file.info(msg)

    def warning(self, msg):
        self.prefect.warning(msg)
        self.file.warning(msg)
