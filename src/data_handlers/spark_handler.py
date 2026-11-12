from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Self

from pyspark.sql import DataFrame, SparkSession

DEFAULT_SPARK_PACKAGES = (
    "org.postgresql:postgresql:42.7.14",
    "com.clickhouse:clickhouse-jdbc:0.11.1:all",
    "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0",
)


class SparkHandler:
    """Small wrapper around Spark Data Sources used by the project."""

    def __init__(
        self,
        app_name: str = "dwh-loader",
        master: str = "local[*]",
        packages: Sequence[str] | None = None,
        configs: Mapping[str, str] | None = None,
        spark: SparkSession | None = None,
    ) -> None:
        self._owns_spark = spark is None
        if spark is not None:
            self.spark = spark
            return

        builder = (
            SparkSession.builder.master(master)
            .appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
        )
        resolved_packages = DEFAULT_SPARK_PACKAGES if packages is None else packages
        if resolved_packages:
            builder = builder.config(
                "spark.jars.packages", ",".join(resolved_packages)
            )
        for key, value in (configs or {}).items():
            builder = builder.config(key, value)
        self.spark = builder.getOrCreate()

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
        if self._owns_spark:
            self.spark.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
