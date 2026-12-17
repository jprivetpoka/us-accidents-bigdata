import os
import psycopg2

EXPECTED_TOTAL = 7728394
EXPECTED_HIGH_SEVERITY = 1504047

TABLES = {
    "accidents_by_state_year": (
        388,
        "year, state, accident_count, high_severity_count"
    ),
    "accidents_by_weather_year": (
        68,
        "year, weather_group, accident_count, "
        "high_severity_count, high_severity_pct"
    ),
    "accidents_by_time": (
        793,
        "year, hour, is_weekend, day_night, "
        "accident_count, high_severity_count"
    )
}

with psycopg2.connect(
    host="postgres",
    port=5432,
    dbname="analytics",
    user="postgres",
    password=os.environ["POSTGRES_PASSWORD"]
) as conn:

    with conn.cursor() as cur:

        # 1. Проверяем все промежуточные таблицы
        for table, (expected_rows, columns) in TABLES.items():

            cur.execute(f"""
                SELECT
                    COUNT(*),
                    SUM(accident_count),
                    SUM(high_severity_count)
                FROM public.{table}_stage
            """)

            rows, total, high_severity = cur.fetchone()

            if (
                rows != expected_rows
                or total != EXPECTED_TOTAL
                or high_severity != EXPECTED_HIGH_SEVERITY
            ):
                raise ValueError(f"Ошибка проверки таблицы {table}_stage")

            print(f"Проверка {table}_stage: OK")

        # 2. Обновляем основные таблицы
        for table, (expected_rows, columns) in TABLES.items():

            cur.execute(f"DELETE FROM public.{table}")

            cur.execute(f"""
                INSERT INTO public.{table} ({columns})
                SELECT {columns}
                FROM public.{table}_stage
            """)

            if cur.rowcount != expected_rows:
                raise ValueError(f"Ошибка обновления таблицы {table}")

            # 3. Удаляем промежуточную таблицу
            cur.execute(f"DROP TABLE public.{table}_stage")

print("Все аналитические таблицы успешно обновлены")