import yfinance as yf
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import sqlite3
import logging
import time
import json
from typing import Dict, List, Optional

from data_quality import DataQualityAssessor

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_pipeline.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class ETLConfig:
    """Конфігурація ETL-процесу"""

    def __init__(self, config_file=None):
        # Варіант 3
        self.tickers = ['MSFT', 'VOD.L', 'ACF.AX', 'TUA.AX']
        self.lookback_days = 365
        self.update_frequency = 'daily'
        self.calculation_window = 20
        self.rsi_period = 14
        self.db_path = 'financial_data.db'
        self.raw_table = 'raw_quotes'
        self.aggregated_table = 'aggregated_metrics'
        self.quality_table = 'data_quality'

        if config_file:
            with open(config_file, 'r', encoding='utf-8') as f:
                config_data = json.load(f)
            for key, value in config_data.items():
                setattr(self, key, value)
        logger.info(f"Конфігурація завантажена: {self.tickers}")


class DataExtractor:
    """Витяг даних з Yahoo Finance"""

    def __init__(self, config: ETLConfig):
        self.config = config
        self.logger = logging.getLogger('DataExtractor')
        self.extraction_stats: Dict[str, dict] = {}

    def extract_ticker(self, ticker: str, start_date: datetime, end_date: datetime) -> Optional[pd.DataFrame]:
        start_time = time.perf_counter()
        try:
            self.logger.info(f"Завантаження даних для {ticker}")
            df = yf.download(
                ticker,
                start=start_date,
                end=end_date,
                progress=False,
                auto_adjust=True
            )

            if df.empty:
                self.logger.warning(f"Немає даних для {ticker}")
                self.extraction_stats[ticker] = {
                    'success': False,
                    'rows': 0,
                    'duration_sec': time.perf_counter() - start_time,
                    'error': 'Порожній DataFrame'
                }
                return None

            if isinstance(df.columns, pd.MultiIndex):
                df.columns = df.columns.get_level_values(0)

            df['ticker'] = ticker
            df['extraction_date'] = datetime.now()
            df['data_source'] = 'Yahoo Finance'

            duration = time.perf_counter() - start_time
            self.extraction_stats[ticker] = {
                'success': True,
                'rows': len(df),
                'duration_sec': duration,
                'error': None
            }
            self.logger.info(f"Завантажено {len(df)} днів для {ticker} за {duration:.2f} с")
            return df

        except Exception as e:
            duration = time.perf_counter() - start_time
            self.logger.error(f"Помилка завантаження {ticker}: {e}")
            self.extraction_stats[ticker] = {
                'success': False,
                'rows': 0,
                'duration_sec': duration,
                'error': str(e)
            }
            return None

    def extract_all(self) -> Dict[str, pd.DataFrame]:
        end_date = datetime.now()
        start_date = end_date - timedelta(days=self.config.lookback_days)
        data = {}
        for ticker in self.config.tickers:
            df = self.extract_ticker(ticker, start_date, end_date)
            if df is not None:
                data[ticker] = df
        self.logger.info(f"Витяг завершено: {len(data)} тікерів")
        return data


class DataTransformer:
    """Трансформація даних: очищення, розрахунок метрик, агрегація"""

    def __init__(self, config: ETLConfig):
        self.config = config
        self.logger = logging.getLogger('DataTransformer')

    def clean_data(self, df: pd.DataFrame) -> pd.DataFrame:
        df_clean = df.copy()
        before = len(df_clean)
        df_clean = df_clean[~df_clean.index.duplicated(keep='first')]
        after = len(df_clean)
        if before > after:
            self.logger.info(f"Видалено {before - after} дублікатів")

        if df_clean.isnull().any().any():
            price_cols = ['Open', 'High', 'Low', 'Close', 'Volume']
            for col in price_cols:
                if col in df_clean.columns:
                    df_clean[col] = df_clean[col].ffill()
            self.logger.info("Заповнено пропуски")
        return df_clean

    def calculate_returns(self, df: pd.DataFrame) -> pd.DataFrame:
        df_returns = df.copy()
        df_returns['simple_return'] = df_returns['Close'].pct_change()
        df_returns['log_return'] = np.log(df_returns['Close'] / df_returns['Close'].shift(1))
        df_returns['cumulative_return'] = (1 + df_returns['simple_return']).cumprod() - 1
        self.logger.info("Розраховано доходності")
        return df_returns

    def calculate_technical_indicators(self, df: pd.DataFrame) -> pd.DataFrame:
        df_indicators = df.copy()
        window = self.config.calculation_window
        rsi_period = self.config.rsi_period

        df_indicators['sma_20'] = df_indicators['Close'].rolling(window=window).mean()
        df_indicators['ema_20'] = df_indicators['Close'].ewm(span=window, adjust=False).mean()
        df_indicators['volatility'] = df_indicators['simple_return'].rolling(window=window).std() * np.sqrt(252)

        delta = df_indicators['Close'].diff()
        gain = delta.where(delta > 0, 0).rolling(window=rsi_period).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=rsi_period).mean()
        rs = gain / loss
        df_indicators['rsi'] = 100 - (100 / (1 + rs))

        exp1 = df_indicators['Close'].ewm(span=12, adjust=False).mean()
        exp2 = df_indicators['Close'].ewm(span=26, adjust=False).mean()
        df_indicators['macd'] = exp1 - exp2
        df_indicators['macd_signal'] = df_indicators['macd'].ewm(span=9, adjust=False).mean()

        self.logger.info("Розраховано технічні індикатори")
        return df_indicators

    def aggregate_daily(self, df: pd.DataFrame) -> pd.DataFrame:
        df_agg = df.copy()
        df_agg['day_of_week'] = df_agg.index.dayofweek
        df_agg['month'] = df_agg.index.month
        df_agg['year'] = df_agg.index.year
        df_agg['quarter'] = df_agg.index.quarter
        return df_agg

    def transform_ticker(self, df: pd.DataFrame, ticker: str) -> pd.DataFrame:
        self.logger.info(f"Трансформація даних для {ticker}")
        df_clean = self.clean_data(df)
        df_returns = self.calculate_returns(df_clean)
        df_indicators = self.calculate_technical_indicators(df_returns)
        df_final = self.aggregate_daily(df_indicators)
        df_final['ticker'] = ticker
        df_final['calculation_date'] = datetime.now()
        self.logger.info(f"Трансформацію завершено: {len(df_final)} записів")
        return df_final

    def transform_all(self, raw_data: Dict[str, pd.DataFrame]) -> Dict[str, pd.DataFrame]:
        transformed = {}
        for ticker, df in raw_data.items():
            transformed[ticker] = self.transform_ticker(df, ticker)
        self.logger.info("Трансформацію всіх даних завершено")
        return transformed


class DataLoader:
    """Завантаження даних у SQLite"""

    def __init__(self, config: ETLConfig):
        self.config = config
        self.logger = logging.getLogger('DataLoader')
        self.connection = None
        self.load_stats: Dict[str, dict] = {}

    def connect(self):
        try:
            self.connection = sqlite3.connect(self.config.db_path)
            self.logger.info(f"Підключено до БД: {self.config.db_path}")
            return True
        except Exception as e:
            self.logger.error(f"Помилка підключення: {e}")
            return False

    def close(self):
        if self.connection:
            self.connection.close()
            self.logger.info("З'єднання закрито")

    def _get_value(self, value, default=None):
        if value is None:
            return default
        if isinstance(value, pd.Timestamp):
            return value.to_pydatetime()
        if isinstance(value, pd.Series):
            if len(value) > 0:
                return self._get_value(value.iloc[0], default)
            return default
        if hasattr(value, 'item'):
            try:
                return value.item()
            except Exception:
                pass
        if pd.isna(value):
            return default
        return value

    def create_tables(self):
        cursor = self.connection.cursor()

        cursor.execute(f'''
        CREATE TABLE IF NOT EXISTS {self.config.raw_table} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            date DATE NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            volume INTEGER,
            extraction_date TIMESTAMP,
            data_source TEXT,
            UNIQUE(ticker, date)
        )
        ''')

        cursor.execute(f'''
        CREATE TABLE IF NOT EXISTS {self.config.aggregated_table} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            date DATE NOT NULL,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            volume INTEGER,
            simple_return REAL,
            log_return REAL,
            cumulative_return REAL,
            sma_20 REAL,
            ema_20 REAL,
            volatility REAL,
            rsi REAL,
            macd REAL,
            macd_signal REAL,
            day_of_week INTEGER,
            month INTEGER,
            year INTEGER,
            quarter INTEGER,
            calculation_date TIMESTAMP,
            UNIQUE(ticker, date)
        )
        ''')

        cursor.execute(f'''
        CREATE TABLE IF NOT EXISTS {self.config.quality_table} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            calculation_date TIMESTAMP,
            completeness REAL,
            accuracy REAL,
            consistency REAL,
            timeliness REAL,
            validity REAL,
            uniqueness REAL,
            overall REAL,
            recommendation TEXT
        )
        ''')

        self.connection.commit()
        self.logger.info("Таблиці створено/перевірено")

    def load_raw_data(self, data: Dict[str, pd.DataFrame]):
        cursor = self.connection.cursor()
        total_inserted = 0
        errors = 0

        for ticker, df in data.items():
            ticker_start = time.perf_counter()
            ticker_inserted = 0
            ticker_errors = 0
            self.logger.info(f"Завантаження сирих даних для {ticker}")

            for idx, row in df.iterrows():
                try:
                    date_val = self._get_value(idx)
                    if isinstance(date_val, pd.Timestamp):
                        date_val = date_val.to_pydatetime().date()

                    cursor.execute(f'''
                    INSERT OR REPLACE INTO {self.config.raw_table}
                    (ticker, date, open, high, low, close, volume, extraction_date, data_source)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ''', (
                        ticker,
                        date_val,
                        self._get_value(row.get('Open', None)),
                        self._get_value(row.get('High', None)),
                        self._get_value(row.get('Low', None)),
                        self._get_value(row.get('Close', None)),
                        self._get_value(row.get('Volume', None)),
                        self._get_value(row.get('extraction_date', datetime.now())),
                        self._get_value(row.get('data_source', 'Yahoo Finance'))
                    ))
                    total_inserted += 1
                    ticker_inserted += 1
                except Exception as e:
                    errors += 1
                    ticker_errors += 1
                    if errors <= 5:
                        self.logger.error(f"Помилка вставки {ticker} {idx}: {e}")

            expected = len(df)
            loss_pct = ((expected - ticker_inserted) / expected * 100) if expected > 0 else 0
            self.load_stats[ticker] = {
                'expected_rows': expected,
                'loaded_rows': ticker_inserted,
                'errors': ticker_errors,
                'loss_pct': loss_pct,
                'success_rate': (ticker_inserted / expected * 100) if expected > 0 else 0,
                'duration_sec': time.perf_counter() - ticker_start
            }

        self.connection.commit()
        self.logger.info(f"Завантажено {total_inserted} сирих записів (помилок: {errors})")

    def load_aggregated_data(self, data: Dict[str, pd.DataFrame]):
        cursor = self.connection.cursor()
        total_inserted = 0
        errors = 0

        for ticker, df in data.items():
            self.logger.info(f"Завантаження агрегованих даних для {ticker}")
            for idx, row in df.iterrows():
                try:
                    date_val = self._get_value(idx)
                    if isinstance(date_val, pd.Timestamp):
                        date_val = date_val.to_pydatetime().date()

                    values = (
                        ticker,
                        date_val,
                        self._get_value(row.get('Open', None)),
                        self._get_value(row.get('High', None)),
                        self._get_value(row.get('Low', None)),
                        self._get_value(row.get('Close', None)),
                        self._get_value(row.get('Volume', None)),
                        self._get_value(row.get('simple_return', None)),
                        self._get_value(row.get('log_return', None)),
                        self._get_value(row.get('cumulative_return', None)),
                        self._get_value(row.get('sma_20', None)),
                        self._get_value(row.get('ema_20', None)),
                        self._get_value(row.get('volatility', None)),
                        self._get_value(row.get('rsi', None)),
                        self._get_value(row.get('macd', None)),
                        self._get_value(row.get('macd_signal', None)),
                        self._get_value(row.get('day_of_week', None)),
                        self._get_value(row.get('month', None)),
                        self._get_value(row.get('year', None)),
                        self._get_value(row.get('quarter', None)),
                        datetime.now()
                    )
                    cursor.execute(f'''
                    INSERT OR REPLACE INTO {self.config.aggregated_table}
                    (ticker, date, open, high, low, close, volume,
                     simple_return, log_return, cumulative_return,
                     sma_20, ema_20, volatility, rsi, macd, macd_signal,
                     day_of_week, month, year, quarter, calculation_date)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ''', values)
                    total_inserted += 1
                except Exception as e:
                    errors += 1
                    if errors <= 5:
                        self.logger.error(f"Помилка вставки агрегованих {ticker} {idx}: {e}")

        self.connection.commit()
        self.logger.info(f"Завантажено {total_inserted} агрегованих записів (помилок: {errors})")

    def load_quality_metrics(self, quality_report: pd.DataFrame):
        cursor = self.connection.cursor()
        total_inserted = 0
        for ticker, row in quality_report.iterrows():
            try:
                cursor.execute(f'''
                INSERT INTO {self.config.quality_table}
                (ticker, calculation_date, completeness, accuracy, consistency,
                 timeliness, validity, uniqueness, overall, recommendation)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    ticker,
                    datetime.now(),
                    self._get_value(row.get('Completeness', None)),
                    self._get_value(row.get('Accuracy', None)),
                    self._get_value(row.get('Consistency', None)),
                    self._get_value(row.get('Timeliness', None)),
                    self._get_value(row.get('Validity', None)),
                    self._get_value(row.get('Uniqueness', None)),
                    self._get_value(row.get('Overall', None)),
                    self._get_value(row.get('Recommendation', None))
                ))
                total_inserted += 1
            except Exception as e:
                self.logger.error(f"Помилка вставки метрик для {ticker}: {e}")

        self.connection.commit()
        self.logger.info(f"Завантажено {total_inserted} записів метрик якості")


class ETLOrchestrator:
    """Оркестратор ETL-процесу"""

    def __init__(self, config: ETLConfig):
        self.config = config
        self.logger = logging.getLogger('ETLOrchestrator')
        self.extractor = DataExtractor(config)
        self.transformer = DataTransformer(config)
        self.loader = DataLoader(config)
        self.total_duration_sec = 0.0
        self.quality_report = None

    def run_daily_etl(self) -> bool:
        start_time = time.perf_counter()
        self.logger.info("=" * 60)
        self.logger.info("ПОЧАТОК ЩОДЕННОГО ETL-ПРОЦЕСУ")
        self.logger.info("=" * 60)

        try:
            self.logger.info("\n--- ЕТАП 1: ВИТЯГ ДАНИХ ---")
            raw_data = self.extractor.extract_all()
            if not raw_data:
                self.logger.error("Немає даних для обробки")
                return False

            self.logger.info("\n--- ЕТАП 2: ТРАНСФОРМАЦІЯ ДАНИХ ---")
            transformed_data = self.transformer.transform_all(raw_data)

            self.logger.info("\n--- ЕТАП 3: ЗАВАНТАЖЕННЯ ДАНИХ ---")
            if self.loader.connect():
                self.loader.create_tables()
                self.loader.load_raw_data(raw_data)
                self.loader.load_aggregated_data(transformed_data)

                self.logger.info("\n--- ОЦІНКА ЯКОСТІ ДАНИХ ---")
                assessor = DataQualityAssessor(raw_data)
                self.quality_report = assessor.comprehensive_report()

                print("\n" + "=" * 60)
                print("ЗВІТ ПРО ЯКІСТЬ ДАНИХ")
                print("=" * 60)
                print(self.quality_report)

                self.loader.load_quality_metrics(self.quality_report)
                self.loader.close()

            self.total_duration_sec = time.perf_counter() - start_time
            self.logger.info("=" * 60)
            self.logger.info(f"ETL-ПРОЦЕС УСПІШНО ЗАВЕРШЕНО за {self.total_duration_sec:.2f} с")
            self.logger.info("=" * 60)
            return True

        except Exception as e:
            self.total_duration_sec = time.perf_counter() - start_time
            self.logger.error(f"КРИТИЧНА ПОМИЛКА ETL: {e}")
            import traceback
            traceback.print_exc()
            return False


class DataWarehouseAnalytics:
    """Аналітичні запити до сховища даних"""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.connection = None

    def connect(self):
        self.connection = sqlite3.connect(self.db_path)

    def close(self):
        if self.connection:
            self.connection.close()

    def get_daily_report(self, ticker: str, days: int = 30) -> pd.DataFrame:
        query = f"""
        SELECT date, close, simple_return, cumulative_return,
               sma_20, rsi, volatility
        FROM aggregated_metrics
        WHERE ticker = '{ticker}'
        ORDER BY date DESC
        LIMIT {days}
        """
        return pd.read_sql_query(query, self.connection)

    def get_quality_history(self, ticker: str) -> pd.DataFrame:
        query = f"""
        SELECT calculation_date, completeness, accuracy,
               consistency, timeliness, validity, uniqueness, overall
        FROM data_quality
        WHERE ticker = '{ticker}'
        ORDER BY calculation_date DESC
        """
        return pd.read_sql_query(query, self.connection)

    def get_top_performers(self, date: str, n: int = 5) -> pd.DataFrame:
        query = f"""
        SELECT ticker, close, simple_return, cumulative_return
        FROM aggregated_metrics
        WHERE date = '{date}'
        ORDER BY simple_return DESC
        LIMIT {n}
        """
        return pd.read_sql_query(query, self.connection)

    def get_correlation_matrix(self, tickers: List[str]) -> pd.DataFrame:
        returns_data = {}
        for ticker in tickers:
            query = f"""
            SELECT date, simple_return
            FROM aggregated_metrics
            WHERE ticker = '{ticker}'
            ORDER BY date
            """
            df = pd.read_sql_query(query, self.connection)
            if not df.empty:
                df.set_index('date', inplace=True)
                returns_data[ticker] = df['simple_return']
        returns_df = pd.DataFrame(returns_data)
        return returns_df.corr()

    def get_table_counts(self) -> dict:
        tables = ['raw_quotes', 'aggregated_metrics', 'data_quality']
        counts = {}
        for table in tables:
            query = f"SELECT COUNT(*) as cnt FROM {table}"
            counts[table] = pd.read_sql_query(query, self.connection)['cnt'].iloc[0]
        return counts

    def check_duplicates(self) -> pd.DataFrame:
        query = """
        SELECT 'raw_quotes' as table_name, ticker, date, COUNT(*) as cnt
        FROM raw_quotes GROUP BY ticker, date HAVING cnt > 1
        UNION ALL
        SELECT 'aggregated_metrics', ticker, date, COUNT(*)
        FROM aggregated_metrics GROUP BY ticker, date HAVING COUNT(*) > 1
        """
        return pd.read_sql_query(query, self.connection)

    def get_ticker_data(self, ticker: str) -> pd.DataFrame:
        query = f"""
        SELECT *
        FROM aggregated_metrics
        WHERE ticker = '{ticker}'
        ORDER BY date
        """
        return pd.read_sql_query(query, self.connection)


if __name__ == "__main__":
    config = ETLConfig()
    orchestrator = ETLOrchestrator(config)
    success = orchestrator.run_daily_etl()

    if success:
        analytics = DataWarehouseAnalytics(config.db_path)
        analytics.connect()

        print("\nДЕННИЙ ЗВІТ ДЛЯ MSFT:")
        print(analytics.get_daily_report('MSFT', days=5))

        print("\nТОП-5 ТІКЕРІВ:")
        top = analytics.get_top_performers(
            (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
        )
        print(top)

        print("\nІСТОРІЯ ЯКОСТІ ДЛЯ VOD.L:")
        print(analytics.get_quality_history('VOD.L'))

        analytics.close()
