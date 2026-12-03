import os
from urllib.parse import quote_plus

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_handlers.spark_handler import SparkHandler

CLICKHOUSE_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"
POSTGRES_DRIVER = "org.postgresql.Driver"

TABLES = [
    # kind, source, name, source table, target columns, sort key, watermark
    ("jdbc", "pg_main", "products", "public.products",
     "product_id Int64, category String, product_name String, prime_cost Int64",
     "product_id", None),
    ("jdbc", "pg_main", "shops", "public.shops",
     "shop_id String, city String, timezone String, is_only_picking Bool, "
     "is_removed Bool, open_date Date, closing_date Nullable(Date)",
     "shop_id", None),
    ("jdbc", "pg_main", "users", "public.users",
     "user_id String, gender String, birthday Date, registration_date DateTime64(6, 'UTC')",
     "user_id", None),
    ("jdbc", "pg_ml", "shops_daily_completed_orders_predict",
     "public.shops_daily_completed_orders_predict",
     "shop_id String, forecast_date DateTime64(6, 'UTC'), predict_orders Int64, creation_date Date",
     "(shop_id, forecast_date, creation_date)", None),
    ("jdbc", "pg_ml", "shops_daily_all_orders_predict",
     "public.shops_daily_all_orders_predict",
     "shop_id String, forecast_date DateTime64(6, 'UTC'), predict_orders Int64, creation_date Date",
     "(shop_id, forecast_date, creation_date)", None),
    ("jdbc", "pg_ml", "daily_revenue_predict", "public.daily_revenue_predict",
     "forecast_date DateTime64(6, 'UTC'), predict_revenue Int64, creation_date Date, model_name String",
     "(forecast_date, creation_date, model_name)", None),
    ("jdbc", "clickhouse", "interactions", "interactions",
     "interaction_id Int64, user_id Int64, product_id Int64, datetime DateTime64(6, 'UTC'), "
     "interaction_type String, order_id Nullable(String)", "interaction_id", "datetime"),
    ("jdbc", "clickhouse", "orders_history", "orders_history",
     "user_id Int64, product_id Int64, datetime DateTime64(6, 'UTC'), order_id String, "
     "stage String, shop_id String", "(order_id, datetime)", "datetime"),
    ("jdbc", "clickhouse", "products_price_history", "products_price_history",
     "product_id Int64, effective_from DateTime64(6, 'UTC'), price Int64",
     "(product_id, effective_from)", "effective_from"),
    ("jdbc", "clickhouse", "delivery_price_history", "delivery_price_history",
     "object_id String, object_type String, effective_from DateTime64(6, 'UTC'), price Int64",
     "(object_type, object_id, effective_from)", "effective_from"),
    ("mongodb", "mongodb", "competitors_products_price_history", None,
     "parse_id String, product_id Int64, company_name String, datetime DateTime64(3, 'UTC'), "
     "price Nullable(Float64), cost Nullable(Float64), value Nullable(Float64)",
     "(company_name, product_id, datetime, parse_id)", "datetime"),
    ("redis", "redis", "users_cities", "city",
     "user_id String, city String", "user_id", None),
    ("redis", "redis", "users_clusters", "price_cluster",
     "user_id String, price_cluster String", "user_id", None),
]


def load_raw_layer() -> None:
    main_user = os.getenv("POSTGRES_MAIN_USER", "postgres")
    ml_user = os.getenv("POSTGRES_ML_USER", "postgres")
    sources = {
        "pg_main": {
            "url": f"jdbc:postgresql://{os.getenv('POSTGRES_MAIN_HOST', 'localhost')}:{os.getenv('POSTGRES_MAIN_PORT', '5432')}/{os.getenv('POSTGRES_MAIN_DB', main_user)}",
            "driver": POSTGRES_DRIVER, "user": main_user,
            "password": os.getenv("POSTGRES_MAIN_PASSWORD", "practice"),
        },
        "pg_ml": {
            "url": f"jdbc:postgresql://{os.getenv('POSTGRES_ML_HOST', 'localhost')}:{os.getenv('POSTGRES_ML_PORT', '5433')}/{os.getenv('POSTGRES_ML_DB', ml_user)}",
            "driver": POSTGRES_DRIVER, "user": ml_user,
            "password": os.getenv("POSTGRES_ML_PASSWORD", "practice"),
        },
        "clickhouse": {
            "url": f"jdbc:clickhouse://{os.getenv('CLICKHOUSE_HOST', 'localhost')}:{os.getenv('CLICKHOUSE_HTTP_PORT', '8123')}/{os.getenv('CLICKHOUSE_DATABASE', 'default')}",
            "driver": CLICKHOUSE_DRIVER, "user": os.getenv("CLICKHOUSE_USER", "default"),
            "password": os.getenv("CLICKHOUSE_PASSWORD", "practice"),
        },
    }
    dwh = {
        "url": f"jdbc:clickhouse://{os.getenv('DWH_CLICKHOUSE_HOST', 'localhost')}:{os.getenv('DWH_CLICKHOUSE_HTTP_PORT', '8124')}/{os.getenv('DWH_CLICKHOUSE_DATABASE', 'default')}",
        "driver": CLICKHOUSE_DRIVER, "user": os.getenv("DWH_CLICKHOUSE_USER", "default"),
        "password": os.getenv("DWH_CLICKHOUSE_PASSWORD", "practice"),
    }
    mongo_uri = (
        f"mongodb://{quote_plus(os.getenv('MONGO_USER', 'root'))}:"
        f"{quote_plus(os.getenv('MONGO_PASSWORD', 'practice'))}@"
        f"{os.getenv('MONGO_HOST', 'localhost')}:{os.getenv('MONGO_PORT', '27017')}/"
        "?authSource=admin&directConnection=true"
    )
    dwh_properties = {"user": dwh["user"], "password": dwh["password"]}

    with SparkHandler() as handler:
        for kind, source_name, name, source_table, columns, order_by, watermark in TABLES:
            handler.execute_jdbc(
                url=dwh["url"], driver=dwh["driver"], properties=dwh_properties,
                sql=(f"CREATE TABLE IF NOT EXISTS raw_layer.{name} ({columns}) "
                     f"ENGINE = MergeTree ORDER BY {order_by}"),
            )

            if kind == "jdbc":
                source = handler.read(
                    "jdbc", {**sources[source_name], "dbtable": source_table}
                )
            elif kind == "mongodb":
                source = handler.read(
                    "mongodb",
                    {"connection.uri": mongo_uri, "database": os.getenv("MONGO_DATABASE", "shop"),
                     "collection": name},
                ).drop("_id")
                for column in ("price", "cost", "value"):
                    source = source.withColumn(column, F.col(column).cast("double"))
            else:
                value_column = source_table
                source = handler.read(
                    "org.apache.spark.sql.redis",
                    {"host": os.getenv("REDIS_HOST", "localhost"),
                     "port": os.getenv("REDIS_PORT", "6379"),
                     "auth": os.getenv("REDIS_PASSWORD", "practice"),
                     "keys.pattern": f"{name}:*", "key.column": "user_id"},
                    StructType([
                        StructField("user_id", StringType(), False),
                        StructField(value_column, StringType(), True),
                    ]),
                )
            # Если есть поле времени взять только последние значения
            if watermark:
                last_value = handler.read(
                    "jdbc",
                    {**dwh, "dbtable": (
                        f"(SELECT max({watermark}) AS last_value FROM raw_layer.{name}) AS watermark_query"
                    )},
                ).first()["last_value"]
                if last_value is not None:
                    source = source.filter(F.col(watermark) > F.lit(last_value))
            else:
                source.count()
                handler.execute_jdbc(
                    url=dwh["url"], driver=dwh["driver"], properties=dwh_properties,
                    sql=f"TRUNCATE TABLE raw_layer.{name}",
                )

            handler.write(source, "jdbc", {**dwh, "dbtable": f"raw_layer.{name}"})
if __name__ == "__main__":
    load_raw_layer()
