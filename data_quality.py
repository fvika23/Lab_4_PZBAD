"""
Модуль для оцінки якості фінансових даних
Версія: 1.0.0
"""
import pandas as pd
import numpy as np
from datetime import datetime
import logging

logger = logging.getLogger(__name__)


class DataQualityAssessor:
    """
    Клас для оцінки якості даних за 6 критеріями:
    - Повнота (completeness)
    - Точність (accuracy)
    - Узгодженість (consistency)
    - Актуальність (timeliness)
    - Валідність (validity)
    - Унікальність (uniqueness)
    """

    def __init__(self, data_dict):
        self.raw_data = data_dict
        self.processed_data = {}
        self.scores = {}
        self._preprocess_data()
        logger.info(f"DataQualityAssessor ініціалізовано з {len(data_dict)} тікерами")

    def _preprocess_data(self):
        for ticker, df in self.raw_data.items():
            processed = pd.DataFrame(index=df.index)
            for col in ['Open', 'High', 'Low', 'Close', 'Volume']:
                if col in df.columns:
                    if isinstance(df[col], pd.DataFrame):
                        processed[col] = df[col].iloc[:, 0]
                    else:
                        processed[col] = df[col]
                else:
                    processed[col] = np.nan
            self.processed_data[ticker] = processed

    def assess_completeness(self):
        results = {}
        for ticker, df in self.processed_data.items():
            all_days = pd.date_range(start=df.index.min(), end=df.index.max(), freq='D')
            trading_days = len(df)
            calendar_days = len(all_days)
            missing_days = calendar_days - trading_days
            missing_pct = (missing_days / calendar_days) * 100 if calendar_days > 0 else 0

            if 'Volume' in df.columns:
                volume_series = df['Volume']
                zero_volume = (volume_series == 0).sum()
                zero_volume_pct = (zero_volume / trading_days) * 100 if trading_days > 0 else 0
            else:
                zero_volume = 0
                zero_volume_pct = 0

            completeness = 1.0 - (missing_pct / 100) - (zero_volume_pct / 100 * 0.5)
            completeness = max(0, min(1, completeness))

            results[ticker] = {
                'score': completeness,
                'details': {
                    'trading_days': trading_days,
                    'calendar_days': calendar_days,
                    'missing_days': missing_days,
                    'missing_pct': missing_pct,
                    'zero_volume': zero_volume,
                    'zero_volume_pct': zero_volume_pct
                }
            }
        self.scores['completeness'] = results
        return results

    def assess_accuracy(self):
        results = {}
        for ticker, df in self.processed_data.items():
            issues = []
            penalty = 0

            if (df['High'] < df['Low']).any():
                issues.append("High < Low")
                penalty += 0.1
            if (df['High'] < df['Close']).any():
                issues.append("High < Close")
                penalty += 0.1
            if (df['Low'] > df['Close']).any():
                issues.append("Low > Close")
                penalty += 0.1
            if (df['Close'] <= 0).any():
                issues.append("Негативні ціни")
                penalty += 0.2

            returns = df['Close'].pct_change() * 100
            extreme_returns = (abs(returns) > 20).sum()
            if extreme_returns > 0:
                extreme_pct = (extreme_returns / len(df)) * 100 if len(df) > 0 else 0
                issues.append(f"{extreme_returns} днів зі зміною >20% ({extreme_pct:.1f}%)")
                penalty += extreme_pct / 100

            z_scores = np.abs((df['Close'] - df['Close'].mean()) / df['Close'].std())
            extreme_z = (z_scores > 5).sum()
            if extreme_z > 0:
                issues.append(f"{extreme_z} викидів за Z-оцінкою >5σ")
                penalty += extreme_z / len(df) * 2 if len(df) > 0 else 0

            accuracy = max(0, 1 - penalty)
            results[ticker] = {
                'score': accuracy,
                'details': {
                    'issues': issues,
                    'penalty': penalty,
                    'extreme_returns': extreme_returns,
                    'extreme_z': extreme_z
                }
            }
        self.scores['accuracy'] = results
        return results

    def assess_consistency(self):
        results = {}
        for ticker, df in self.processed_data.items():
            intervals = df.index.to_series().diff().dt.days
            intervals = intervals.dropna()

            if len(intervals) > 0:
                normal_intervals = intervals.isin([1, 3]).sum()
                consistency_pct = (normal_intervals / len(intervals)) * 100
                large_gaps = intervals[intervals > 5]
                consistency = consistency_pct / 100
                if len(large_gaps) > 0:
                    consistency *= (1 - len(large_gaps) / len(intervals))
            else:
                consistency = 1.0
                large_gaps = []
                normal_intervals = 0
                consistency_pct = 100

            results[ticker] = {
                'score': consistency,
                'details': {
                    'min_interval': intervals.min() if len(intervals) > 0 else 0,
                    'max_interval': intervals.max() if len(intervals) > 0 else 0,
                    'avg_interval': intervals.mean() if len(intervals) > 0 else 0,
                    'normal_intervals_pct': consistency_pct,
                    'large_gaps': len(large_gaps),
                    'large_gaps_dates': [d.strftime('%Y-%m-%d') for d in large_gaps.index[:3]] if len(large_gaps) > 0 else []
                }
            }
        self.scores['consistency'] = results
        return results

    def assess_timeliness(self):
        results = {}
        current_date = datetime.now()
        for ticker, df in self.processed_data.items():
            last_date = df.index.max()
            days_delay = (current_date - last_date).days

            if days_delay <= 1:
                timeliness = 1.0
                status = "Актуально"
            elif days_delay <= 5:
                timeliness = 0.8
                status = "Невелика затримка"
            elif days_delay <= 20:
                timeliness = 0.5
                status = "Застарілі дані"
            elif days_delay <= 60:
                timeliness = 0.2
                status = "Критично застарілі"
            else:
                timeliness = 0.0
                status = "Архівні дані"

            results[ticker] = {
                'score': timeliness,
                'details': {
                    'last_date': last_date.strftime('%Y-%m-%d'),
                    'days_delay': days_delay,
                    'status': status
                }
            }
        self.scores['timeliness'] = results
        return results

    def assess_validity(self):
        results = {}
        for ticker, df in self.processed_data.items():
            violations = []
            penalty = 0

            if (df['Close'] <= 0).any():
                violations.append("Негативні або нульові ціни")
                penalty += 0.2
            if 'Volume' in df.columns and (df['Volume'] < 0).any():
                violations.append("Від'ємний об'єм торгів")
                penalty += 0.1

            returns = df['Close'].pct_change().dropna()
            if len(returns) > 0:
                volatility = returns.std() * np.sqrt(252)
                if volatility > 1.0:
                    violations.append(f"Екстремальна волатильність: {volatility:.1%}")
                    penalty += min(0.3, volatility / 5)
            else:
                volatility = 0

            no_change = (df['Close'] == df['Open']).sum()
            no_change_pct = no_change / len(df) if len(df) > 0 else 0
            if no_change_pct > 0.5:
                violations.append(f"Аномально багато днів без змін: {no_change_pct:.1%}")
                penalty += 0.2

            validity = max(0, 1 - penalty)
            results[ticker] = {
                'score': validity,
                'details': {
                    'violations': violations,
                    'penalty': penalty,
                    'volatility': volatility if 'volatility' in locals() else 0,
                    'no_change_pct': no_change_pct
                }
            }
        self.scores['validity'] = results
        return results

    def assess_uniqueness(self):
        results = {}
        for ticker, df in self.processed_data.items():
            issues = []
            penalty = 0

            duplicate_dates = df.index.duplicated().sum()
            if duplicate_dates > 0:
                issues.append(f"{duplicate_dates} дублікатів дат")
                penalty += duplicate_dates / len(df) if len(df) > 0 else 0

            duplicate_rows = df.duplicated().sum()
            if duplicate_rows > 0:
                issues.append(f"{duplicate_rows} повних дублікатів рядків")
                penalty += (duplicate_rows / len(df)) * 2 if len(df) > 0 else 0

            price_duplicates = (df['Close'] == df['Close'].shift(1)).sum()
            price_dup_pct = price_duplicates / len(df) if len(df) > 0 else 0
            if price_dup_pct > 0.1:
                issues.append(f"Аномально багато повторів цін: {price_dup_pct:.1%}")
                penalty += price_dup_pct

            uniqueness = max(0, 1 - min(penalty, 1))
            results[ticker] = {
                'score': uniqueness,
                'details': {
                    'issues': issues,
                    'penalty': penalty,
                    'duplicate_dates': duplicate_dates,
                    'duplicate_rows': duplicate_rows,
                    'price_duplicates_pct': price_dup_pct
                }
            }
        self.scores['uniqueness'] = results
        return results

    def comprehensive_report(self):
        self.assess_completeness()
        self.assess_accuracy()
        self.assess_consistency()
        self.assess_timeliness()
        self.assess_validity()
        self.assess_uniqueness()

        report_data = []
        for ticker in self.processed_data.keys():
            row = {'Ticker': ticker}
            for criterion in ['completeness', 'accuracy', 'consistency',
                              'timeliness', 'validity', 'uniqueness']:
                criterion_name = criterion.capitalize()
                if criterion in self.scores and ticker in self.scores[criterion]:
                    row[criterion_name] = self.scores[criterion][ticker]['score']
                else:
                    row[criterion_name] = 0.0

            scores = [row[c.capitalize()] for c in ['completeness', 'accuracy', 'consistency',
                                                     'timeliness', 'validity', 'uniqueness']]
            row['Overall'] = np.mean(scores)

            if row['Overall'] < 0.5:
                row['Recommendation'] = 'НЕ ПРИДАТНІ'
            elif row['Overall'] < 0.7:
                row['Recommendation'] = 'Обмежене використання'
            elif row['Overall'] < 0.9:
                row['Recommendation'] = 'Придатні'
            else:
                row['Recommendation'] = 'ВІДМІННА якість'

            report_data.append(row)

        report_df = pd.DataFrame(report_data)
        if 'Ticker' in report_df.columns:
            report_df = report_df.set_index('Ticker')
        return report_df

    def detailed_report(self, ticker):
        if ticker not in self.processed_data:
            return f"Тікер {ticker} не знайдено"

        print(f"\n{'='*60}")
        print(f"ДЕТАЛЬНИЙ ЗВІТ ПРО ЯКІСТЬ ДАНИХ: {ticker}")
        print(f"{'='*60}")
        for criterion in ['completeness', 'accuracy', 'consistency',
                          'timeliness', 'validity', 'uniqueness']:
            if criterion in self.scores and ticker in self.scores[criterion]:
                data = self.scores[criterion][ticker]
                print(f"\n► {criterion.upper()}: {data['score']:.1%}")
                if 'details' in data:
                    for key, value in data['details'].items():
                        if isinstance(value, list):
                            if value:
                                print(f"  • {key}: {', '.join(str(v) for v in value[:3])}")
                                if len(value) > 3:
                                    print(f"    ... та ще {len(value) - 3}")
                        elif isinstance(value, float):
                            print(f"  • {key}: {value:.2f}")
                        else:
                            print(f"  • {key}: {value}")


def assess_data_quality(data_dict):
    assessor = DataQualityAssessor(data_dict)
    return assessor.comprehensive_report()


__version__ = "1.0.0"
