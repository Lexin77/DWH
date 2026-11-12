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
    """Use Spark DataFrames to read and write database sources.

    JDBC drivers and Spark data-source connectors are resolved by Spark on the
    JVM classpath. Set ``packages`` to override the default Maven coordinates,
    or pass ``spark.jars`` in ``configs`` to use local JAR files.
    """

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

    def read_jdbc(
        self,
        *,
        url: str,
        table: str,
        properties: Mapping[str, str],
        options: Mapping[str, str] | None = None,
    ) -> DataFrame:
        """Read a table (or parenthesized subquery) through Spark JDBC."""
        reader = (
            self.spark.read.format("jdbc")
            .option("url", url)
            .option("dbtable", table)
            .options(**dict(properties))
        )
        if options:
            reader = reader.options(**dict(options))
        return reader.load()

    def read_jdbc_query(
        self,
        *,
        url: str,
        query: str,
        properties: Mapping[str, str],
        options: Mapping[str, str] | None = None,
    ) -> DataFrame:
        """Read a SELECT query through Spark JDBC."""
        reader = (
            self.spark.read.format("jdbc")
            .option("url", url)
            .option("query", query)
            .options(**dict(properties))
        )
        if options:
            reader = reader.options(**dict(options))
        return reader.load()

    def write_jdbc(
        self,
        dataframe: DataFrame,
        *,
        url: str,
        table: str,
        properties: Mapping[str, str],
        mode: str = "append",
        options: Mapping[str, str] | None = None,
    ) -> None:
        """Write a DataFrame through Spark JDBC.

        ``append`` is the safe default for ClickHouse tables. For a full
        refresh, explicitly truncate the destination first with
        :meth:`execute_jdbc`, then append the new DataFrame.
        """
        if mode not in {"append", "overwrite", "error", "ignore"}:
            raise ValueError("mode must be append, overwrite, error, or ignore")

        writer = (
            dataframe.write.format("jdbc")
            .option("url", url)
            .option("dbtable", table)
            .options(**dict(properties))
            .mode(mode)
        )
        if options:
            writer = writer.options(**dict(options))
        writer.save()

    def execute_jdbc(
        self,
        *,
        url: str,
        statement: str,
        properties: Mapping[str, str],
    ) -> None:
        """Execute a DDL or maintenance statement using Spark's JVM/JDBC.

        This is useful for commands such as ``TRUNCATE TABLE`` that are not
        DataFrame reads or writes. It does not create a Python DB connection.
        """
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

    def read_mongodb(
        self,
        *,
        uri: str,
        database: str,
        collection: str,
        options: Mapping[str, str] | None = None,
    ) -> DataFrame:
        """Read a MongoDB collection through MongoDB's Spark connector."""
        reader = (
            self.spark.read.format("mongodb")
            .option("connection.uri", uri)
            .option("database", database)
            .option("collection", collection)
        )
        if options:
            reader = reader.options(**dict(options))
        return reader.load()

    def read_redis_hashes(
        self,
        *,
        uri: str,
        key_pattern: str,
        schema: str | None = None,
        options: Mapping[str, str] | None = None,
    ) -> DataFrame:
        """Read Redis HASH keys through the Redis Spark data-source connector.

        The connector JAR must be supplied in ``packages`` or ``spark.jars``.
        """
        reader = (
            self.spark.read.format("redis")
            .option("connection.uri", uri)
            .option("type", "KEYS")
            .option("keyPattern", key_pattern)
            .option("keyType", "hash")
        )
        if schema:
            reader = reader.option("schema", schema)
        if options:
            reader = reader.options(**dict(options))
        return reader.load()

    def read_format(
        self,
        provider: str,
        options: Mapping[str, str],
        schema: Any | None = None,
    ) -> DataFrame:
        """Read through any Spark Data Source connector already on the classpath."""
        reader = self.spark.read.format(provider).options(**dict(options))
        if schema is not None:
            reader = reader.schema(schema)
        return reader.load()

    def close(self) -> None:
        if self._owns_spark:
            self.spark.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
