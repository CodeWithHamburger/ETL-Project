## Запуск проекта локально

1. Клонируйте репозиторий
git clone https://github.com/твой_ник/airflow-etl-examples.git
cd airflow-etl-examples

2. Создайте файл .env из шаблона
cp .env.example .env

3. Заполните .env (если хотите изменить дефолтные логины/пароли):
Airflow: admin / admin (по умолчанию)
PostgreSQL: airflow / airflow
ClickHouse: default / (пустой, или укажите свой)

4. Запустите
docker compose up -d

5. Airflow UI: http://localhost:8080
Логин/пароль: admin / admin

6. ClickHouse доступен по:
HTTP: http://localhost:8123/play (логин: default, пароль: пустой или из .env)
Native: localhost:9000 (default / пустой)