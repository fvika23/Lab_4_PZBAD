"""Швидкий перегляд даних з SQLite через консоль."""
import sqlite3
import sys

import pandas as pd

DB_PATH = "financial_data.db"


def show_tables():
    conn = sqlite3.connect(DB_PATH)
    tables = pd.read_sql_query(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name", conn
    )
    print("Таблиці:")
    for name in tables["name"]:
        cnt = pd.read_sql_query(f"SELECT COUNT(*) as cnt FROM {name}", conn)["cnt"].iloc[0]
        print(f"  - {name}: {cnt} записів")
    conn.close()


def show_ticker(ticker: str, limit: int = 10):
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql_query(
        f"""
        SELECT date, close, simple_return, rsi, volatility
        FROM aggregated_metrics
        WHERE ticker = ?
        ORDER BY date DESC
        LIMIT ?
        """,
        conn,
        params=(ticker, limit),
    )
    print(f"\nОстанні {limit} записів для {ticker}:")
    print(df.to_string(index=False))
    conn.close()


if __name__ == "__main__":
    if not sys.argv[1:]:
        show_tables()
    else:
        show_ticker(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 10)
