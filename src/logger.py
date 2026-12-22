"""Small Log4j wrapper used by the local PySpark assignment."""

from typing import Optional

from pyspark import SparkContext


class Log4py:
    """Wrapper around Spark's Log4j logger."""

    def __init__(self, spark: SparkContext,
                 custom_prefix: Optional[str] = "") -> None:
        config = spark.getConf()
        if not custom_prefix:
            app_id = config.get("spark.app.id")
            app_name = config.get("spark.app.name")
            custom_prefix = f"<{app_name} {app_id}>"

        log4j = spark._jvm.org.apache.log4j
        self._logger = log4j.LogManager.getLogger(custom_prefix)

    def error(self, message: str) -> None:
        self._logger.error(message)

    def info(self, message: str) -> None:
        self._logger.info(message)

    def warning(self, message: str) -> None:
        self._logger.warn(message)

    def warn(self, message: str) -> None:
        """Backward-compatible alias used by the original starter code."""
        self.warning(message)
