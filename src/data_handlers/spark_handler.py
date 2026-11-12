from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Self

from pyspark.sql import DataFrame, SparkSession

DEFAULT_SPARK_PACKAGES = (
    "org.postgresql:postgresql:42.7.14",
    "com.clickhouse:clickhouse-jdbc:0.11.1:all",
    "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0",
)


class SparkHandler:
    """Small wrapper around Spark Data Sources used by the project."""

    def __init__(self) -> None:
        self.spark = (
            SparkSession.builder.master("local[*]")
            .appName("dwh-loader")
            .config("spark.sql.session.timeZone", "UTC")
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
        statement: str,
        properties: Mapping[str, str],
    ) -> None:
        """Execute DDL/maintenance SQL, such as TRUNCATE, through Spark's JVM."""
        jvm = self.spark.sparkContext._jvm
        java_properties = jvm.java.util.Properties()
        driver = properties.get("driver")
        if driver:
            jvm.java.lang.Class.forName(driver)
        for key, value in properties.items():
            java_properties.setProperty(key, value)

        connection = jvm.java.sql.DriverManager.getConnection(url, java_properties)
        jdbc_statement: Any = None
        try:
            jdbc_statement = connection.createStatement()
            jdbc_statement.execute(statement)
        finally:
            if jdbc_statement is not None:
                jdbc_statement.close()
            connection.close()

    def close(self) -> None:
        self.spark.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
