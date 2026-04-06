from datetime import datetime
# from datetime import timezone
import requests
import pandas as pd

from airflow import DAG

# from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@task
def extract():
    """Извлечение данных из API"""
    url = "https://jsonplaceholder.typicode.com/posts"
    response = requests.get(url, timeout=10)
    response.raise_for_status()

    data = response.json()

    cleaned = [
        {
            "user_id": item["userId"],
            "post_id": item["id"],
            "title": item["title"],
            "body": item["body"],
            "extracted_at": datetime.utcnow().isoformat(),
        }
        for item in data
    ]

    print(f"Извлечено {len(cleaned)} постов")
    return cleaned


@task
def transform(raw_data):
    """Трансформация: добавляем длину заголовка и фильтруем"""
    if not raw_data:
        raise ValueError("Не получены данные из extract!")

    df = pd.DataFrame(raw_data)
    df["title_length"] = df["title"].str.len()
    df = df[df["title_length"] > 30]  # только посты с длинными заголовками

    print(f"После трансформации осталось {len(df)} записей")

    return df.to_dict("records") # возвращаем список словарей


@task
def load(transformed_data):
    """Загрузка в PostgreSQL"""
    if not transformed_data:
        print("Нет данных для загрузки")
        return

    hook = PostgresHook(postgres_conn_id="postgres_default")

    # Создаём таблицу если её нет
    hook.run(
        """
    CREATE TABLE IF NOT EXISTS jsonplaceholder_posts_tf (
        user_id      INTEGER,
        post_id      INTEGER PRIMARY KEY,
        title        TEXT,
        body         TEXT,
        extracted_at TIMESTAMP,
        title_length INTEGER
    );
    """
    )

    # Готовим данные для вставки
    values = [
        (
            r["user_id"],
            r["post_id"],
            r["title"],
            r["body"],
            r["extracted_at"],
            r["title_length"],
        )
        for r in transformed_data
    ]

    # Вставляем данные
    insert_query = """
    INSERT INTO jsonplaceholder_posts_tf 
    (user_id, post_id, title, body, extracted_at, title_length)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (post_id) DO NOTHING;
    """

    hook.insert_rows(table="jsonplaceholder_posts", rows=values)
    print(f"Успешно загружено {len(values)} записей")


with DAG(
    dag_id="01_etl_jsonplaceholder_to_postgres",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # пока запускаем вручную
    catchup=False,
    tags=["etl", "taskflow", "postgres"],
    max_active_runs=1,
) as dag:

    extracted = extract()
    transformed = transform(extracted)
    load(transformed)
