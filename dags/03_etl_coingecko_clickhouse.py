from datetime import datetime, timedelta, timezone
import requests
import pandas as pd
import xml.etree.ElementTree as ET
from airflow import DAG
from airflow.sdk import task
from airflow_clickhouse_plugin.hooks.clickhouse import ClickHouseHook


@task(retries=3, retry_delay=timedelta(minutes=1))
def extract_crypto():
    """Извлечение из CoinGecko API (топ-10 крипт)"""

    url = "https://api.coingecko.com/api/v3/coins/markets"
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 10,
        "page": 1,
        "sparkline": "false",
        "price_change_percentage": "24h",
    }
    response = requests.get(url, params=params, timeout=15)
    response.raise_for_status()

    data = response.json()[:10]

    raw_data = [
        {
            "id": item["id"],
            "symbol": item["symbol"],
            "name": item["name"],
            "price_usd": item["current_price"],
            "market_cap": item["market_cap"],
            "total_volume": item["total_volume"],
            "last_updated": datetime.fromisoformat(
                item["last_updated"].replace("Z", "+00:00")
            ),
            "rank": item["market_cap_rank"],
            "ath": item["ath"],
            "ath_date": (
                datetime.fromisoformat(item["ath_date"].replace("Z", "+00:00"))
                if item.get("ath_date")
                else None
            ),
        }
        for item in data
    ]

    print(f"Извлечено {len(raw_data)} записей")
    return raw_data


@task(retries=3, retry_delay=timedelta(minutes=1))
def extract_rub_rate():
    """Extract курс USD → RUB с ЦБ РФ"""
    url = "https://www.cbr.ru/scripts/XML_daily.asp"

    response = requests.get(url, timeout=10)
    response.raise_for_status()

    root = ET.fromstring(response.content)
    usd_rate = None

    for valute in root.findall(".//Valute"):
        if valute.find("CharCode").text == "USD":
            value_str = valute.find("Value").text.replace(",", ".")
            usd_rate = float(value_str)
            break

    if usd_rate is None:
        raise ValueError("Не удалось найти курс USD в ответе ЦБ РФ")

    rub_rate_date = root.get("Date")  # дата курса в формате ДД.ММ.ГГГГ
    print(f"Курс USD/RUB на {rub_rate_date}: {usd_rate}")

    return {
        "usd_to_rub": usd_rate,
        "rate_date": datetime.strptime(rub_rate_date, "%d.%m.%Y").date(),
    }


@task(retries=2, retry_delay=timedelta(minutes=1))
def transform(raw_data, rub_rate_info):
    """Трансформация + валидация"""

    validation_now = datetime.now(timezone.utc)

    if not raw_data or len(raw_data) < 5:  # Валидация: минимум 5 записей
        raise ValueError("Недостаточно данных от API!")

    df = pd.DataFrame(raw_data)

    # Валидация типов и дублей
    assert df["price_usd"].dtype == float, "Цены должны быть float!"
    assert df["id"].duplicated().sum() == 0, "Дубли по ID"
    assert df["price_usd"].min() > 0, "Цена не может быть отрицательной!"
    assert df["rank"].dtype == int, "Ранк должен быть int!"

    # Жёсткая проверка дат на будущее
    if (df["last_updated"] > validation_now).any():
        future_ids = df[df["last_updated"] > validation_now]["id"].tolist()
        raise ValueError(f"last_updated в будущем для: {future_ids}")

    if (
        df["ath_date"].notna().any()
        and (df["ath_date"].dropna() > validation_now).any()
    ):
        future_ath_ids = df[df["ath_date"] > validation_now]["id"].tolist()
        raise ValueError(f"ath_date в будущем для: {future_ath_ids}")

    # Мягкая проверка свежести (warning)
    for _, row in df.iterrows():
        age = validation_now - row["last_updated"]
        if age > timedelta(minutes=10):
            print(f"WARNING: {row['id']} — данные старше 10 мин: возраст {age}")
        else:
            print(f"OK: {row['id']} — возраст {age}")

    # Обогащение: цена в рублях
    usd_to_rub = rub_rate_info["usd_to_rub"]
    df["price_rub"] = df["price_usd"] * usd_to_rub

    print(f"После трансформации: {len(df)} записей")

    # Самое важное: конвертируем даты в чистый datetime
    # Это гарантированно убирает Timestamp
    records = []
    for _, row in df.iterrows():
        record = row.to_dict()
        record['last_updated'] = row['last_updated'].to_pydatetime() if pd.notnull(row['last_updated']) else None
        record['ath_date'] = row['ath_date'].to_pydatetime() if pd.notnull(row['ath_date']) else None
        records.append(record)

    print(f"После трансформации: {len(records)} записей")
    return records  # ← теперь чистый список словарей с datetime


@task(retries=2, retry_delay=timedelta(minutes=1))
def load(transformed_data):
    """Загрузка в ClickHouse + создание витрины"""
    if not transformed_data:
        print("Нет данных")
        return

    hook = ClickHouseHook(clickhouse_conn_id="clickhouse_default")

    hook.execute("TRUNCATE TABLE etl_db.crypto_markets")
    hook.execute("TRUNCATE TABLE etl_db.crypto_current_view")

    # Создание таблицы (если нет)
    hook.execute(
        """
    CREATE TABLE IF NOT EXISTS etl_db.crypto_markets (
        id              String,
        symbol          String,
        name            String,
        price_usd       Float64,
        price_rub       Float64,         
        market_cap      UInt64,
        total_volume    UInt64,
        last_updated    DateTime,
        rank            UInt32,
        ath             Float64,
        ath_date        Nullable(DateTime)
    ) ENGINE = ReplacingMergeTree()
    ORDER BY (id, last_updated)
    """
    )

    # Batch-вставка (hook.insert_rows не всегда есть; используем execute)

    hook.execute(
        """
        INSERT INTO etl_db.crypto_markets 
        (id, symbol, name, price_usd, price_rub, market_cap, total_volume, last_updated, rank, ath, ath_date)
        VALUES
        """,
        [
            (
                r["id"],
                r["symbol"],
                r["name"],
                r["price_usd"],
                r["price_rub"],
                r["market_cap"],
                r["total_volume"],
                r["last_updated"],
                r["rank"],
                r["ath"],
                r["ath_date"],
            )
            for r in transformed_data
        ],
    )

    hook.execute("OPTIMIZE TABLE etl_db.crypto_markets FINAL")

    print(f"Загружено {len(transformed_data)} записей")

    # Создание materialized view (витрины) — тоже через run
    hook.execute(
        """
    CREATE MATERIALIZED VIEW IF NOT EXISTS etl_db.crypto_current_view
    ENGINE = ReplacingMergeTree()
    ORDER BY id
    POPULATE
    AS SELECT
        id,
        anyLast(symbol)          AS symbol,
        anyLast(name)            AS name,
        anyLast(price_usd)       AS price_usd,
        anyLast(price_rub)       AS price_rub,
        anyLast(market_cap)      AS market_cap,
        anyLast(total_volume)    AS total_volume,
        anyLast(rank)            AS rank,
        anyLast(ath)             AS ath,
        anyLast(ath_date)        AS ath_date,
        anyLast(last_updated)    AS last_updated
    FROM etl_db.crypto_markets
    GROUP BY id
    """
    )

    hook.execute("OPTIMIZE TABLE etl_db.crypto_current_view FINAL")

    print("Витрина crypto_current_view создана/обновлена")


with DAG(
    dag_id="03_etl_coingecko_rub",
    start_date=datetime(2026, 1, 1),  # Текущая дата
    schedule="@hourly",  # раз в час для актуальности
    catchup=False,
    tags=[
        "etl",
        "taskflow",
        "crypto",
        "clickhouse",
        "rub",
        "coingecko",
        "ЦБ РФ",
        "Витрина",
    ],
) as dag:

    crypto_raw = extract_crypto()
    rub_rate = extract_rub_rate()
    enriched = transform(crypto_raw, rub_rate)
    load(enriched)
