# Dockerfile
FROM apache/airflow:3.1.5

# Устанавливаем нужные пакеты
USER airflow
RUN pip install --no-cache-dir \
    airflow-clickhouse-plugin \
    clickhouse-driver  # клиент ClickHouse, на всякий случай

# Возвращаем права (если нужно)
USER root
RUN chown -R airflow /opt/airflow

USER airflow