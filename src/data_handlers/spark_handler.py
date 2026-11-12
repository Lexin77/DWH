from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from typing import Any, Self

from pyspark.sql import DataFrame, SparkSession

DEFAULT_SPARK_PACKAGES = (
    "org.postgresql:postgresql:42.7.14",
    "com.clickhouse:clickhouse-jdbc-all:0.11.1",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.7.0",
    "com.redislabs:spark-redis_2.12:3.1.0",
)


class SparkHandler:
    """Small wrapper around Spark Data Sources used by the project."""

    def __init__(self) -> None:
        os.environ["PYSPARK_PYTHON"] = sys.executable
        self.spark = (
            SparkSession.builder.master("local[*]")
            .appName("dwh-loader")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
            .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
            .config("spark.jars.packages", ",".join(DEFAULT_SPARK_PACKAGES))
            .getOrCreate()
        )

    def read(
        self,
        provider: str,
        options: Mapping[str, str],
        schema: Any | None = None,
    ) -> DataFrame:
        reader = self.spark.read.format(provider).options(**dict(options))
        if schema is not None:
            reader = reader.schema(schema)
        return reader.load()

    def write(
        self,
        dataframe: DataFrame,
        provider: str,
        options: Mapping[str, str],
    ) -> None:
        dataframe.write.format(provider).options(**dict(options)).mode("append").save()

    def execute_jdbc(
        self,
        *,
        url: str,
        sql: str,
        driver: str,
        properties: Mapping[str, str],
    ) -> None:
        """Execute DDL/maintenance SQL, such as TRUNCATE, through Spark's JVM."""
        jvm = self.spark.sparkContext._jvm
        driver_class = jvm.java.lang.Thread.currentThread().getContextClassLoader().loadClass(driver)
        jdbc_driver = driver_class.newInstance()
        java_properties = jvm.java.util.Properties()
        for key, value in properties.items():
            java_properties.setProperty(key, value)

        connection = jdbc_driver.connect(url, java_properties)
        try:
            jdbc_statement = connection.createStatement()
            try:
                jdbc_statement.execute(sql)
            finally:
                jdbc_statement.close()
        finally:
            connection.close()

    def close(self) -> None:
        self.spark.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
