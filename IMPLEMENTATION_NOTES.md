# Реализация задания 1 и ручной запуск

## Задание 3 — Airflow, 19 ноября 2026

- Добавлен `compose.airflow.yaml`. Сервис `airflow` использует `apache/airflow:3.3.1` и команду `standalone`, сеть `data_stack`, порт `127.0.0.1:8080` и том `airflow_data:/opt/airflow`. Включён `SimpleAuthManager`, учебные DAG отключены, параллелизм ограничен двумя задачами.
- В существующий контейнер `dwh-airflow-1` вручную установлены OpenJDK `17.0.21` и `procps`. Через уже доступный `uv` создано окружение `/home/airflow/spark-venv` с Python `3.12.13`, PySpark `3.5.4` и Py4J `0.10.9.7`. Сам Airflow использует свой Python `3.13`.
- Для установки PySpark использован локальный wheel из кэша. Кэш коннекторов Spark скопирован из локальной `.ivy2` в `/home/airflow/.ivy2`. Проверены вычисление с Python workers и загрузка классов PostgreSQL, ClickHouse, MongoDB и Redis через `SparkHandler`.
- Добавлен `dags/load_raw_layer.py`. DAG `load_raw_layer` вызывает существующий загрузчик командой `uv run --no-project --env-file .env.airflow /home/airflow/spark-venv/bin/python -m scripts.load_raw_layer` из `/home/airflow/project` через `BashOperator`. `PYTHONPATH` указывает на эту папку, `SPARK_LOCAL_IP` задан как `127.0.0.1`.
- В `scripts/load_raw_layer.py` имя Spark Data Source для Redis заменено с `redis` на `org.apache.spark.sql.redis`. С установленным коннектором `com.redislabs:spark-redis_2.12:3.1.0` короткое имя вызывало `AnalysisException`; используется полный класс провайдера существующего коннектора.
- Расписание выбрано `0 3 * * *`, то есть ежедневно в 03:00 по `Asia/Yekaterinburg`. Заданы `catchup=False`, один активный запуск, одна повторная попытка через пять минут и ограничение времени задачи двумя часами. Применяются стандартные настройки BashOperator — код завершения 99 означает пропуск, остальные ненулевые коды означают ошибку. Последняя строка стандартного вывода сохраняется в XCom.
- В Airflow созданы шесть Connections по настройкам работающих контейнеров. При сокращении DAG текущие поля Connections перенесены в `/home/airflow/project/.env.airflow`. Этот файл читает `uv run`, пароли в код DAG не записываются. Дальнейшие настройки загрузчика нужно менять в `.env.airflow`; изменения Connections автоматически в этот файл не переносятся. Тип Connections — `generic`, поскольку загрузчик работает через собственные Spark-коннекторы.

| Connection ID | Host | Port | Schema |
|---|---|---:|---|
| `postgres_main` | `postgres_main` | 5432 | база исходного PostgreSQL main |
| `postgres_ml` | `postgres_ml` | 5432 | база исходного PostgreSQL ML |
| `clickhouse` | `clickhouse` | 8123 | `default` |
| `dwh_clickhouse` | `host.docker.internal` | 8124 | `default` |
| `mongodb` | `mongodb` | 27017 | `shop` |
| `redis` | `redis` | 6379 | пусто |

Первый запуск выявил ошибку JDBC ClickHouse при разборе имени `dwh_clickhouse` с подчёркиванием — драйвер формировал порт `8123:8123`. Для текущего Docker Desktop Connection DWH переключён на `host.docker.internal:8124`, опубликованный порт того же контейнера. Это подключение требует доступности имени `host.docker.internal` в среде запуска. Ошибка описана также в [ClickHouse/clickhouse-java #2792](https://github.com/ClickHouse/clickhouse-java/issues/2792).

### Сокращение DAG по примеру

Файл `dags/load_raw_layer.py` сокращён до 24 строк. По просьбе пользователя удалены явные параметры `skip_on_exit_code` и `do_xcom_push`, используются значения по умолчанию BashOperator. Большой блок `env` заменён чтением файла `.env.airflow` через уже установленный `uv`. Файл создан только внутри контейнера с правами `0600`; локальный `.env` проекта не используется для контейнерных подключений. Сохранены часовой пояс и расписание, ограничение одного активного запуска, повторная попытка и таймаут задачи. Команда использует установленный Python из `spark-venv`. Проверено точное совпадение загруженных переменных с прежними настройками DAG. Проверочный запуск `manual__compact_dag_verification` завершился со статусом `success`. После него все 13 таблиц повторно сравнены с источниками, исторические ключи и максимальные даты совпали, содержимое Redis-наборов совпало полностью. Проверки Ruff для DAG и `git diff --check` проходят.

### Обновление кода в текущем контейнере

Папки `scripts` и `src` скопированы в `/home/airflow/project`, DAG — в `/opt/airflow/dags`. После изменения файлов в репозитории копию в контейнере следует обновлять из корня проекта.

```sh
docker cp scripts dwh-airflow-1:/home/airflow/project/
docker cp src dwh-airflow-1:/home/airflow/project/
docker cp dags/load_raw_layer.py dwh-airflow-1:/opt/airflow/dags/load_raw_layer.py
```

При необходимости немедленно перечитать DAG можно выполнить следующую команду.

```sh
docker exec dwh-airflow-1 airflow dags reserialize
```

### Запуск и просмотр результата

```sh
docker compose -f compose.yaml -f compose.airflow.yaml up -d airflow
docker exec dwh-airflow-1 airflow dags unpause load_raw_layer
docker exec dwh-airflow-1 airflow dags trigger load_raw_layer
docker exec dwh-airflow-1 airflow dags list-runs load_raw_layer
```

Веб-интерфейс доступен по `http://localhost:8080`, логин `admin`. Пароль хранится внутри контейнера в `/opt/airflow/simple_auth_manager_passwords.json.generated`. В интерфейсе нужно открыть DAG `load_raw_layer`, выбрать запуск и задачу `load_raw_layer`, затем открыть её логи. Connections доступны в административных настройках.

Установки Java и Python-окружение, кэш коннекторов, файл `.env.airflow` и копия проекта в `/home/airflow` сохраняются при обычном перезапуске контейнера. При его пересоздании их потребуется восстановить. DAG, служебная база Airflow, Connections и логи находятся в томе `airflow_data`, который переживает пересоздание контейнера. Удаление этого тома удалит и эти данные.

### Проверка загрузки через Airflow

Перед запуском DAG количества строк всех 13 таблиц совпали с источниками. Для исторических ClickHouse-таблиц проверены количество уникальных ключей и максимальное время, для MongoDB — количество строк, уникальные ключи в DWH и максимальное время. Содержимое обоих Redis-наборов сравнено полностью.

После включения расписания Airflow создал первый scheduled-запуск за ближайшее прошедшее время, а ручной проверочный запуск поставил в очередь. Во время проверки исправлены адрес DWH для JDBC и имя Redis Data Source. После исправлений остановившиеся задачи отправлены на повторное выполнение.

Оба запуска `scheduled__2026-11-18T22:00:00+00:00` и `manual__verification_1` завершились со статусом `success`. Итоговое сравнение с источниками прошло для всех 13 таблиц. Снимки до запусков и после них совпали по количествам строк, историческим ключам и максимальным датам. Повторная загрузка исторических записей не обнаружена. Ошибок импорта DAG нет, расписание включено. На момент проверки следующий автоматический запуск назначен на 20 ноября 2026 в 03:00 по Екатеринбургу (`2026-11-19 22:00 UTC`).

| Таблица `raw_layer` | Строк после двух успешных запусков |
|---|---:|
| `products` | 1 000 |
| `shops` | 20 |
| `users` | 1 000 |
| `shops_daily_completed_orders_predict` | 106 560 |
| `shops_daily_all_orders_predict` | 106 560 |
| `daily_revenue_predict` | 7 332 |
| `interactions` | 10 000 |
| `orders_history` | 1 838 |
| `products_price_history` | 52 814 |
| `delivery_price_history` | 953 |
| `competitors_products_price_history` | 984 000 |
| `users_cities` | 1 000 |
| `users_clusters` | 1 000 |

Проверка `ruff check dags/load_raw_layer.py` проходит. Для `scripts/load_raw_layer.py` линтер сообщает четыре замечания `ISC004` на строках с составными SQL-схемами. Сравнение с версией из `HEAD` подтвердило, что все четыре замечания существовали до текущего изменения.

## Реализация задания 2 — этап 1

- В `compose.yaml` добавлен отдельный сервис `dwh_clickhouse` на образе ClickHouse. Он подключён к сети `data_stack`, хранит данные в собственных Docker volumes и имеет healthcheck.
- Порты хоста для DWH ClickHouse: HTTP `8124` и native `9001`; порты исходного ClickHouse (`8123` и `9000`) не менялись. Внутри Compose к DWH следует подключаться по имени `dwh_clickhouse` и внутреннему порту `8123`.
- Учётные данные настраиваются переменными `DWH_CLICKHOUSE_USER` и `DWH_CLICKHOUSE_PASSWORD`; по умолчанию используются `default` и `practice` для локального учебного окружения.
- Проверка конфигурации: `docker compose -f compose.yaml config --services` успешно выводит все шесть сервисов, включая `dwh_clickhouse`.
- Схемы `raw_layer`, `stage_layer` и `data_marts` и загрузка данных в рамках этого этапа ещё не добавлены.

## Реализация задания 2 — этап 3: PySpark

- PySpark закреплён на `3.5.4` в `requirements.txt` и `pyproject.toml`. Локально установлена Eclipse Temurin Java `17.0.21+9` в `jdk-17.0.21+9/`; системная Java 27 не менялась, JDK каталог исключён из Git.
- Для повторяемой обработки `DateTime64` JVM Spark запускается с `-Duser.timezone=UTC`, а Spark SQL session также использует UTC. Без JVM-настройки ClickHouse JDBC сдвигал даты на часовой пояс машины (`Asia/Yekaterinburg`), что приводило к повторной дозагрузке последних строк.
- Пользователь подтвердил, что схемы `raw_layer`, `stage_layer` и `data_marts` уже созданы в DWH ClickHouse.
- В `src/data_handlers/spark_handler.py` добавлен компактный `SparkHandler` без настраиваемых полей конструктора: он создаёт локальный `SparkSession` с UTC, задаёт Python worker тем же интерпретатором, что и driver, и добавляет стандартные JAR-пакеты. Он предоставляет общие методы `read()` и append-записи `write()` через Spark Data Sources и выполняет DDL/maintenance SQL через `execute_jdbc()` на JVM Spark. JDBC-драйвер обязателен, а Statement и Connection закрываются вложенными `finally`. Полная перезагрузка выполняется отдельным `TRUNCATE`, затем `append`.
- При создании SparkSession в `spark.jars.packages` передаётся PostgreSQL JDBC, ClickHouse JDBC All, MongoDB Spark Connector и `com.redislabs:spark-redis_2.12:3.1.0`. Для ClickHouse используется артефакт `com.clickhouse:clickhouse-jdbc-all:0.11.1`, который включает драйвер и его зависимости.
- Новый Redis Connector `com.redis:redis-spark-connector:0.10.0` на PySpark 4.3 падал с `NoSuchMethodError`, а на Spark 3.5 не включал имя Redis HASH-ключа в DataFrame. Вместо него используется DataFrame API `com.redislabs:spark-redis_2.12:3.1.0`: он успешно проверен на PySpark 3.5.4 и переносит суффикс ключа в `user_id`.
- MongoDB Spark Connector переключён на совместимый с Spark 3.5 артефакт Scala 2.12 `org.mongodb.spark:mongo-spark-connector_2.12:10.7.0`.
- Добавлен `scripts/load_raw_layer.py` и команда `make load-raw`: сценарий переносит все 13 наборов — 10 SQL-таблиц через Spark JDBC, MongoDB-коллекцию через MongoDB Spark Connector и два Redis HASH-набора через Redis Spark Connector. Истории в SQL и MongoDB дозагружаются по времени, справочники/прогнозы и Redis-наборы очищаются перед полной загрузкой.
- Настройки всех 13 таблиц собраны в `TABLES`; общий цикл по конфигурации выполняет подготовку таблицы, чтение источника, очистку или watermark и запись в DWH. `CREATE TABLE IF NOT EXISTS` нужен для первого запуска: перед загрузкой база `raw_layer` была пустой.
- Полная загрузка выполнена дважды. После исправления UTC все 13 таблиц содержат ожидаемые строки; повторный запуск оставил counts неизменными. Максимальные даты и уникальные ключи исторических таблиц проверены сравнением источников и DWH.

Этот документ фиксирует, что изменилось относительно исходного состояния репозитория (`2059527`), и как сейчас запустить проект вручную.

## Что изменилось относительно исходного репозитория

### Документация схем

- Добавлена [карта исходных таблиц и типов](DATA_SOURCES.md) для трёх групп PostgreSQL-таблиц, четырёх ClickHouse-таблиц, MongoDB-коллекции и двух логических наборов Redis.
- В карте отмечены поля, которые присутствуют в DataFrame, но не перечислены в README: `shop_id` в истории заказов и `company_name` в истории цен конкурентов.
- В README уточнены правила выбора часовых поясов для заказов, интеракций и ценовых историй.

### Инициализация и загрузка

- В `scripts/init_raw_data.py` реализованы конфигурации подключений и запись DataFrame во все источники.
- Таблицы PostgreSQL создаются при первой загрузке, а при повторной загрузке заменяются данными заново.
- Таблицы ClickHouse создаются по DataFrame и заполняются; повторный запуск очищает таблицу перед вставкой.
- Коллекция MongoDB пересоздаётся и заполняется заново; создаётся составной индекс по `product_id` и `datetime`.
- Данные Redis хранятся в HASH-ключах `users_cities:{user_id}` и `users_clusters:{user_id}`. При повторном запуске удаляются только ключи этих двух наборов, остальные ключи Redis не затрагиваются.
- Хендлер ClickHouse распознаёт Python-даты и даты-время в колонках с типом `object`, чтобы создавать для них `DateTime64(6, 'UTC')`, а не `String`.
- В `ClickHouseHandler` добавлены создание базы и таблиц по DataFrame, включая вывод типов и nullable-колонок. PostgreSQL-хендлер обрабатывает UUID и `date`, ограничивает размер пакета вставки и получил метод чтения результата запроса в DataFrame. MongoDB-хендлер сериализует UUID и Python `date`.
- Генерация истории интеракций сортирует события по времени и перенумеровывает их после сортировки. История заказов сохраняет `shop_id`, переносит магазин между событиями одного заказа и формирует независимые копии при переходах между статусами. Исправлены генерация поля `value` в истории цен конкурентов и строковый тип идентификатора объекта для тарифов доставки.
- `init_databases_connections()` создаёт конфигурации и хендлеры для источников. Хендлеры входят в обычный блок `with`, который закрывает их после загрузки.
- В `load_data_to_databases()` имена SQL-таблиц перечислены в `TABLE_NAMES`, а запись в PostgreSQL выполняется двумя явными циклами. Для фиксированного набора из пяти баз используется обычный `with`; `ExitStack` и вспомогательная функция `load_tables()` не нужны.

### Запуск и локальные файлы

- Для первого локального запуска в `scripts/init_raw_data.py` заданы уменьшенные объёмы напрямую; для загрузки этих объёмов не требуется `.env`.
- В `compose.yaml` заданы локальные значения по умолчанию, healthcheck-и для пяти контейнеров и Docker volumes для хранения данных БД.
- `make run` запускает `docker compose up -d --wait`, затем выполняет загрузчик из `.venv`.
- `make init` создаёт `.venv` стандартной командой Python и устанавливает зависимости через `pip` из `requirements.txt`; для этого `uv` не требуется.
- `.gitignore` исключает `.env`, `.venv`, локальные тома баз и настройки `.vscode` из Git.
- В зависимости добавлен драйвер `psycopg[binary]`; список `requirements.txt` позволяет установить зависимости через `pip`.

В Compose и Python-коде заданы локальные значения подключений по умолчанию, включая тестовые пароли `practice`. Используй их только для локального учебного окружения. Compose подхватывает параметры из `.env`; Python-скрипт читает параметры подключения из окружения процесса или использует свои значения по умолчанию.

## Ручной запуск с чистого окружения

Нужны Docker с Compose v2, Python 3.12 или новее и `pip`.

Из корня репозитория выполни:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
docker compose -f compose.yaml up -d --wait
```

Затем запусти загрузку данных:

```sh
.venv/bin/python -m scripts.init_raw_data
```

Вместо создания окружения и установки зависимостей вручную можно выполнить `make init`, а затем `make run`. `make init` создаст `.venv` и установит зависимости из `requirements.txt`. `make run` поднимет контейнеры и запустит загрузчик автоматически.

## Запуск через Docker Desktop

1. Установи и запусти Docker Desktop, дождись статуса **Engine running**.
2. Подготовь Python-окружение по шагам выше: контейнеры запускают базы данных, а скрипт загрузки запускается на компьютере.
3. Открой в Docker Desktop раздел **Containers** и выбери **Open Compose file** или **Add** → **Local**. Укажи `compose.yaml` из корня репозитория. Если такой пункт в твоей версии отсутствует, открой терминал в папке проекта и выполни `docker compose -f compose.yaml up -d --wait` — запущенная Compose-группа появится в Docker Desktop.
4. Убедись, что все шесть сервисов (`postgres_main`, `postgres_ml`, `clickhouse`, `dwh_clickhouse`, `mongodb`, `redis`) запущены и прошли healthcheck.
5. В терминале проекта запусти загрузчик: `make run` (после `make init`) либо команды ручного запуска выше. Docker Desktop сам по себе не выполняет загрузку данных: Python-скрипт обращается к опубликованным портам баз на компьютере.

Чтобы остановить базы, выбери Compose-группу в Docker Desktop и нажми **Stop**, либо выполни `docker compose -f compose.yaml down` в терминале.

### Хранение данных контейнеров

Для каталогов данных PostgreSQL, ClickHouse, MongoDB и Redis используются именованные Docker volumes. Они хранятся под управлением Docker и помогают избежать ошибок `Permission denied` при `chown`, которые могут возникать, когда контейнер пытается изменить владельца файлов в смонтированной папке проекта. Старые bind-каталоги в `./data` не удаляются, но Compose больше не использует их. Новые volumes будут пустыми при первом запуске; после запуска `make run` загрузчик заново наполнит источники данными. Не выполняй `docker compose down -v`, если хочешь сохранить данные в Docker volumes.

## Объёмы данных и повторный запуск

В `scripts/init_raw_data.py` заданы умеренные объёмы:

```python
UNIQUE_USERS_NUM = 1_000
UNIQUE_SHOPS_NUM = 20
NUM_UNIQUE_INTERACTIONS = 10_000
```

Эти значения можно изменить в коде. Исходные полные объёмы сохранены рядом в комментарии: 1 миллион пользователей, 30 тысяч магазинов и 100 миллионов интеракций. Переменные объёмов из `.env` больше не используются.

Каждый запуск `scripts.init_raw_data` генерирует случайные данные заново и заменяет существующие наборы в SQL-таблицах и MongoDB, а также ключи соответствующих пространств Redis. Docker-контейнеры и их данные остаются запущенными/сохранёнными после загрузки. Остановить контейнеры без удаления данных можно командой:

```sh
docker compose -f compose.yaml down
```

## Проверка выполненного запуска

Для запуска с приведёнными выше объёмами загрузка была выполнена успешно. Проверенные количества строк:

| Источник | Таблица или коллекция | Строк |
|---|---|---:|
| PostgreSQL main | `products` | 1 000 |
| PostgreSQL main | `shops` | 20 |
| PostgreSQL main | `users` | 1 000 |
| PostgreSQL ML | `shops_daily_completed_orders_predict` | 106 560 |
| PostgreSQL ML | `shops_daily_all_orders_predict` | 106 560 |
| PostgreSQL ML | `daily_revenue_predict` | 7 332 |
| ClickHouse | `interactions` | 10 000 |
| ClickHouse | `orders_history` | 2 141 |
| ClickHouse | `products_price_history` | 51 335 |
| ClickHouse | `delivery_price_history` | 1 457 |
| MongoDB | `competitors_products_price_history` | 984 000 |
| Redis | ключи `users_cities:*` и `users_clusters:*` | 2 000 суммарно |

Числа для случайно сгенерированных заказов и историй цен могут отличаться при следующем запуске.

## Коммиты этапа

- `e894a3d` — карта исходных таблиц и типов.
- `964926b` — реализация инициализации и загрузки источников.
- `4f152ef` — исправления запуска в текущем окружении и исключение локальных файлов из Git.
- `469165b` — документация по реализации и ручному запуску.
- `a9e21e2` — переход настройки окружения с `uv` на стандартные `venv` и `pip`.
- `4dc4f3c` — упрощение потока создания хендлеров и загрузки данных.
- `9b608d7` — удаление вспомогательной функции `load_tables()`.
- `68d8b79` — переход с bind-каталогов в `./data` на именованные Docker volumes для данных баз.

## Прочие изменения относительно исходного состояния

- Добавлены healthcheck-и для всех пяти контейнеров; Compose может дождаться готовности сервисов перед запуском загрузчика.
- Вместо заглушек в `scripts/init_raw_data.py` реализованы сбор датафреймов, конфигурирование подключений и загрузка PostgreSQL, ClickHouse, MongoDB и Redis.
- Уменьшенные объёмы для первого локального запуска заданы непосредственно в `scripts/init_raw_data.py`; исходные большие значения оставлены в комментарии.
- Проверка содержимого при описанном запуске подтверждает размеры таблиц для одного случайного набора. Из-за случайной генерации размеры заказов и историй могут меняться.
