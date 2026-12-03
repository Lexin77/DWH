-- Выполняй запросы отдельно, в указанных подключениях.
-- Для новой демонстрации выбери свободный ID и замени его в обоих запросах.

-- 1. DWH (порт 8124). До добавления события должно быть 0.
-- После запуска DAG и статуса Success повтори запрос: должно быть 1.
-- После ещё одного запуска DAG должно остаться 1.
SELECT count() AS copies
FROM raw_layer.interactions
WHERE interaction_id = 900000002;

-- 2. ИСТОЧНИК (порт 8123). Выполни вставку ОДИН РАЗ, затем запусти DAG.
-- Тестовое событие останется в данных.
INSERT INTO interactions
    (interaction_id, user_id, product_id, datetime, interaction_type, order_id)
SELECT
    900000002, 1, 1,
    greatest(now64(6, 'UTC'), max(datetime)) + INTERVAL 1 SECOND,
    'airflow_demo', NULL
FROM interactions;

-- 3. УДАЛЕНИЕ ТЕСТОВЫХ СОБЫТИЙ после демонстрации.
-- Дождись завершения DAG. Выполняй запросы отдельно в указанных подключениях.
-- Сначала ИСТОЧНИК (порт 8123).
ALTER TABLE interactions
DELETE WHERE interaction_type = 'airflow_demo'
SETTINGS mutations_sync = 1;

-- Затем DWH (порт 8124).
ALTER TABLE raw_layer.interactions
DELETE WHERE interaction_type = 'airflow_demo'
SETTINGS mutations_sync = 1;

-- После удаления первый SELECT в этом файле снова должен показать 0.
