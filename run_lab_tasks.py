"""
Скрипт для виконання завдань 4, 5, 6 лабораторної роботи 4.
"""
import os
import sqlite3
import time
from datetime import datetime

import pandas as pd

from etl_pipeline import ETLConfig, ETLOrchestrator, DataWarehouseAnalytics

TICKERS = ['MSFT', 'VOD.L', 'ACF.AX', 'TUA.AX']


def run_etl(lookback_days: int, db_path: str) -> dict:
    if os.path.exists(db_path):
        os.remove(db_path)

    config = ETLConfig()
    config.lookback_days = lookback_days
    config.db_path = db_path

    orchestrator = ETLOrchestrator(config)
    start = time.perf_counter()
    success = orchestrator.run_daily_etl()
    total_time = time.perf_counter() - start

    result = {
        'lookback_days': lookback_days,
        'db_path': db_path,
        'success': success,
        'total_time_sec': total_time,
        'extraction_stats': orchestrator.extractor.extraction_stats,
        'load_stats': orchestrator.loader.load_stats,
        'quality_report': orchestrator.quality_report
    }
    return result


def print_task4(stats_365: dict):
    print("\n" + "=" * 70)
    print("ЗАВДАННЯ 4: Час завантаження, успішність, втрата даних")
    print("=" * 70)

    rows = []
    for ticker in TICKERS:
        ext = stats_365['extraction_stats'].get(ticker, {})
        load = stats_365['load_stats'].get(ticker, {})
        rows.append({
            'Тікер': ticker,
            'Час extract (с)': round(ext.get('duration_sec', 0), 2),
            'Час load (с)': round(load.get('duration_sec', 0), 2),
            'Extract успішний': 'Так' if ext.get('success') else 'Ні',
            'Рядків отримано': ext.get('rows', 0),
            'Рядків завантажено': load.get('loaded_rows', 0),
            'Успішність load (%)': round(load.get('success_rate', 0), 2),
            'Втрата даних (%)': round(load.get('loss_pct', 0), 2)
        })

    df = pd.DataFrame(rows)
    print(df.to_string(index=False))


def print_task5(db_path: str):
    print("\n" + "=" * 70)
    print("ЗАВДАННЯ 5: Кількість записів, SQL, цілісність")
    print("=" * 70)

    analytics = DataWarehouseAnalytics(db_path)
    analytics.connect()

    counts = analytics.get_table_counts()
    print("\nКількість записів у таблицях:")
    for table, cnt in counts.items():
        print(f"  {table}: {cnt}")

    print("\nSQL-запит для отримання всіх даних по тікеру MSFT:")
    sql = """
SELECT *
FROM aggregated_metrics
WHERE ticker = 'MSFT'
ORDER BY date;
"""
    print(sql)

    msft_data = analytics.get_ticker_data('MSFT')
    print(f"\nРезультат запиту: {len(msft_data)} записів для MSFT")
    print(msft_data.head(3).to_string(index=False))

    duplicates = analytics.check_duplicates()
    if duplicates.empty:
        print("\nПеревірка дублікатів: дублікатів (ticker, date) НЕ знайдено")
    else:
        print("\nЗнайдені дублікати:")
        print(duplicates.to_string(index=False))

    conn = sqlite3.connect(db_path)
    null_check = pd.read_sql_query("""
        SELECT ticker,
               SUM(CASE WHEN close IS NULL THEN 1 ELSE 0 END) as null_close,
               SUM(CASE WHEN volume IS NULL THEN 1 ELSE 0 END) as null_volume
        FROM raw_quotes
        GROUP BY ticker
    """, conn)
    print("\nПеревірка NULL у raw_quotes:")
    print(null_check.to_string(index=False))
    conn.close()
    analytics.close()


def print_task6(stats_365: dict, stats_730: dict):
    print("\n" + "=" * 70)
    print("ЗАВДАННЯ 6: Порівняння часу виконання (365 vs 730 днів)")
    print("=" * 70)

    comparison = pd.DataFrame([
        {
            'Період (днів)': 365,
            'Загальний час ETL (с)': round(stats_365['total_time_sec'], 2),
            'Тікерів завантажено': len(stats_365['extraction_stats']),
            'БД': stats_365['db_path']
        },
        {
            'Період (днів)': 730,
            'Загальний час ETL (с)': round(stats_730['total_time_sec'], 2),
            'Тікерів завантажено': len(stats_730['extraction_stats']),
            'БД': stats_730['db_path']
        }
    ])
    print(comparison.to_string(index=False))

    diff = stats_730['total_time_sec'] - stats_365['total_time_sec']
    ratio = stats_730['total_time_sec'] / stats_365['total_time_sec'] if stats_365['total_time_sec'] > 0 else 0
    print(f"\nРізниця: +{diff:.2f} с ({ratio:.2f}x повільніше для 730 днів)")


def save_results(stats_365, stats_730):
    with open('lab_results.txt', 'w', encoding='utf-8') as f:
        f.write(f"Лабораторна робота 4 — Варіант 3\n")
        f.write(f"Тікери: {', '.join(TICKERS)}\n")
        f.write(f"Дата виконання: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")

        f.write("=== ЗАВДАННЯ 4 ===\n")
        for ticker in TICKERS:
            ext = stats_365['extraction_stats'].get(ticker, {})
            load = stats_365['load_stats'].get(ticker, {})
            f.write(f"{ticker}: extract={ext.get('duration_sec', 0):.2f}s, ")
            f.write(f"load={load.get('duration_sec', 0):.2f}s, ")
            f.write(f"success={load.get('success_rate', 0):.1f}%, ")
            f.write(f"loss={load.get('loss_pct', 0):.1f}%\n")

        f.write(f"\n=== ЗАВДАННЯ 6 ===\n")
        f.write(f"365 днів: {stats_365['total_time_sec']:.2f}s\n")
        f.write(f"730 днів: {stats_730['total_time_sec']:.2f}s\n")


if __name__ == "__main__":
    print("Запуск ETL для 365 днів...")
    stats_365 = run_etl(365, 'financial_data_365.db')

    print_task4(stats_365)
    print_task5('financial_data_365.db')

    print("\nЗапуск ETL для 730 днів...")
    stats_730 = run_etl(730, 'financial_data_730.db')
    print_task6(stats_365, stats_730)

    save_results(stats_365, stats_730)
    print("\nРезультати збережено у lab_results.txt")
