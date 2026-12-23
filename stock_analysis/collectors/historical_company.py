import argparse
import logging
import math
import threading
import time

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yfinance as yf

from stock_analysis.database import get_connection


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]

LOG_DIR = BASE_DIR / "logs"
DATA_DIR = BASE_DIR / "data"

LOG_DIR.mkdir(parents=True, exist_ok=True)
DATA_DIR.mkdir(parents=True, exist_ok=True)

BATCH_SIZE = 10
MAX_WORKERS = 2
BATCH_DELAY = 15

HISTORY_YEARS = 5
MAX_QUARTERS = HISTORY_YEARS * 4

STOP_EVENT = threading.Event()


# ============================================================
# LOGGING
# ============================================================

logger = logging.getLogger("historical_company")
logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "historical_company.log",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    logger.addHandler(console)
    logger.addHandler(file_handler)


# ============================================================
# EXCEPTIONS
# ============================================================

class RateLimitError(Exception):
    pass


# ============================================================
# DATA CLEANING
# ============================================================

def clean_number(value):

    if value is None:
        return None

    try:

        if pd.isna(value):
            return None

        number = float(value)

        if not math.isfinite(number):
            return None

        return number

    except (TypeError, ValueError):
        return None


def safe_divide(numerator, denominator):

    numerator = clean_number(numerator)
    denominator = clean_number(denominator)

    if numerator is None:
        return None

    if denominator is None or denominator == 0:
        return None

    return numerator / denominator


def percentage_change(current, previous):

    current = clean_number(current)
    previous = clean_number(previous)

    if current is None or previous is None or previous == 0:
        return None

    return ((current - previous) / abs(previous)) * 100


def statement_value(statement, row_name, quarter):

    if not isinstance(statement, pd.DataFrame):
        return None

    if row_name not in statement.index:
        return None

    if quarter not in statement.columns:
        return None

    return clean_number(
        statement.loc[row_name, quarter]
    )


def first_available(statement, row_names, quarter):

    for row_name in row_names:

        value = statement_value(
            statement,
            row_name,
            quarter
        )

        if value is not None:
            return value

    return None


# ============================================================
# RATE LIMIT HANDLING
# ============================================================

def is_rate_limit_error(error):

    message = str(error).lower()

    return (
        type(error).__name__ == "YFRateLimitError"
        or "rate limit" in message
        or "too many requests" in message
        or "429" in message
    )


def safe_fetch(stock, attribute, ticker):

    if STOP_EVENT.is_set():
        raise RateLimitError(
            "Collection stopped due to rate limiting"
        )

    try:

        return getattr(stock, attribute)

    except Exception as error:

        if is_rate_limit_error(error):

            STOP_EVENT.set()

            raise RateLimitError(
                f"{ticker}: Yahoo Finance rate limited"
            ) from error

        logger.warning(
            "%s: Unable to retrieve %s: %s",
            ticker,
            attribute,
            error
        )

        return None


# ============================================================
# LOAD TICKERS
# ============================================================

def load_tickers(limit=None):

    query = """
        SELECT ticker
        FROM current_market_data
        ORDER BY ticker
    """

    if limit is not None:
        query += " LIMIT %s"

    with get_connection() as conn:

        with conn.cursor() as cursor:

            if limit is None:
                cursor.execute(query)
            else:
                cursor.execute(query, (limit,))

            rows = cursor.fetchall()

    return [row[0] for row in rows]


def create_batches(items, size):

    for index in range(0, len(items), size):
        yield items[index:index + size]


# ============================================================
# NORMALIZE QUARTERLY STATEMENTS
# ============================================================

def normalize_statement(statement):

    if not isinstance(statement, pd.DataFrame):
        return pd.DataFrame()

    if statement.empty:
        return pd.DataFrame()

    result = statement.copy()

    normalized_columns = []

    for column in result.columns:

        try:

            normalized_columns.append(
                pd.Timestamp(column).normalize()
            )

        except Exception:

            normalized_columns.append(column)

    result.columns = normalized_columns

    return result


# ============================================================
# EARNINGS HISTORY
# ============================================================

def normalize_earnings_history(history):

    if not isinstance(history, pd.DataFrame):
        return pd.DataFrame()

    if history.empty:
        return pd.DataFrame()

    result = history.copy()

    normalized_index = []

    for index_value in result.index:

        try:

            normalized_index.append(
                pd.Timestamp(index_value).normalize()
            )

        except Exception:

            normalized_index.append(index_value)

    result.index = normalized_index

    return result


def get_earnings_record(history, quarter):

    if history.empty:
        return {}

    if quarter not in history.index:
        return {}

    row = history.loc[quarter]

    if isinstance(row, pd.DataFrame):
        row = row.iloc[-1]

    return row.to_dict()


# ============================================================
# COLLECT HISTORICAL COMPANY DATA
# ============================================================

def collect_historical_company(ticker):

    logger.info(
        "Collecting historical financials for %s",
        ticker
    )

    stock = yf.Ticker(ticker)

    income = normalize_statement(
        safe_fetch(
            stock,
            "quarterly_income_stmt",
            ticker
        )
    )

    balance = normalize_statement(
        safe_fetch(
            stock,
            "quarterly_balance_sheet",
            ticker
        )
    )

    cashflow = normalize_statement(
        safe_fetch(
            stock,
            "quarterly_cashflow",
            ticker
        )
    )

    earnings_history = normalize_earnings_history(
        safe_fetch(
            stock,
            "earnings_history",
            ticker
        )
    )

    if income.empty:
        raise ValueError(
            "Quarterly income statement unavailable"
        )

    quarters = sorted(
        income.columns,
        reverse=True
    )[:MAX_QUARTERS]

    records = []

    for quarter in quarters:

        quarter_date = pd.Timestamp(
            quarter
        ).date()

        earnings = get_earnings_record(
            earnings_history,
            quarter
        )

        # ----------------------------------------------------
        # EARNINGS
        # ----------------------------------------------------

        eps_estimate = clean_number(
            earnings.get("epsEstimate")
        )

        eps_actual = clean_number(
            earnings.get("epsActual")
        )

        if eps_actual is None:

            eps_actual = first_available(
                income,
                ["Diluted EPS", "Basic EPS"],
                quarter
            )

        eps_surprise_percent = None

        if (
            eps_estimate is not None
            and eps_actual is not None
            and eps_estimate != 0
        ):

            eps_surprise_percent = percentage_change(
                eps_actual,
                eps_estimate
            )

        # ----------------------------------------------------
        # REVENUE
        # ----------------------------------------------------

        revenue_actual = first_available(
            income,
            ["Total Revenue", "Operating Revenue"],
            quarter
        )

        # Historical revenue estimates are not reliably
        # available from the quarterly financial statements.
        revenue_estimate = None
        revenue_surprise_percent = None

        # ----------------------------------------------------
        # PROFITABILITY
        # ----------------------------------------------------

        gross_profit = first_available(
            income,
            ["Gross Profit"],
            quarter
        )

        operating_income = first_available(
            income,
            ["Operating Income"],
            quarter
        )

        net_income = first_available(
            income,
            ["Net Income"],
            quarter
        )

        gross_margin = safe_divide(
            gross_profit,
            revenue_actual
        )

        operating_margin = safe_divide(
            operating_income,
            revenue_actual
        )

        net_margin = safe_divide(
            net_income,
            revenue_actual
        )

        # ----------------------------------------------------
        # FINANCIAL HEALTH
        # ----------------------------------------------------

        total_assets = first_available(
            balance,
            ["Total Assets"],
            quarter
        )

        total_liabilities = first_available(
            balance,
            [
                "Total Liabilities Net Minority Interest",
                "Total Liabilities"
            ],
            quarter
        )

        total_debt = first_available(
            balance,
            ["Total Debt"],
            quarter
        )

        cash_and_equivalents = first_available(
            balance,
            ["Cash And Cash Equivalents"],
            quarter
        )

        operating_cash_flow = first_available(
            cashflow,
            ["Operating Cash Flow"],
            quarter
        )

        free_cash_flow = first_available(
            cashflow,
            ["Free Cash Flow"],
            quarter
        )

        # ----------------------------------------------------
        # YEAR-OVER-YEAR GROWTH
        # ----------------------------------------------------

        previous_year_quarter = (
            pd.Timestamp(quarter)
            - pd.DateOffset(years=1)
        )

        previous_revenue = statement_value(
            income,
            "Total Revenue",
            previous_year_quarter
        )

        previous_net_income = statement_value(
            income,
            "Net Income",
            previous_year_quarter
        )

        revenue_growth_yoy = None
        net_income_growth_yoy = None

        if previous_revenue is not None:

            revenue_growth_yoy = percentage_change(
                revenue_actual,
                previous_revenue
            )

        if previous_net_income is not None:

            net_income_growth_yoy = percentage_change(
                net_income,
                previous_net_income
            )

        # ----------------------------------------------------
        # BUILD RECORD
        # ----------------------------------------------------

        record = {

            "ticker": ticker,

            "fiscal_period_end": quarter_date,

            # Do not invent announcement timestamps.
            "earnings_announcement_date": None,

            # The public availability date is unknown
            # unless obtained from a verified source.
            "financial_data_available_at": None,

            "eps_estimate": eps_estimate,
            "eps_actual": eps_actual,

            "eps_surprise_percent":
                eps_surprise_percent,

            "revenue_estimate":
                revenue_estimate,

            "revenue_actual":
                revenue_actual,

            "revenue_surprise_percent":
                revenue_surprise_percent,

            "gross_profit":
                gross_profit,

            "operating_income":
                operating_income,

            "net_income":
                net_income,

            "gross_margin":
                gross_margin,

            "operating_margin":
                operating_margin,

            "net_margin":
                net_margin,

            "revenue_growth_yoy":
                revenue_growth_yoy,

            "net_income_growth_yoy":
                net_income_growth_yoy,

            "total_assets":
                total_assets,

            "total_liabilities":
                total_liabilities,

            "total_debt":
                total_debt,

            "cash_and_equivalents":
                cash_and_equivalents,

            "operating_cash_flow":
                operating_cash_flow,

            "free_cash_flow":
                free_cash_flow,

            "financial_currency": None
        }

        records.append(record)

    return records


# ============================================================
# POSTGRESQL UPSERT
# ============================================================

COLUMNS = [
    "ticker",
    "fiscal_period_end",
    "earnings_announcement_date",
    "financial_data_available_at",
    "eps_estimate",
    "eps_actual",
    "eps_surprise_percent",
    "revenue_estimate",
    "revenue_actual",
    "revenue_surprise_percent",
    "gross_profit",
    "operating_income",
    "net_income",
    "gross_margin",
    "operating_margin",
    "net_margin",
    "revenue_growth_yoy",
    "net_income_growth_yoy",
    "total_assets",
    "total_liabilities",
    "total_debt",
    "cash_and_equivalents",
    "operating_cash_flow",
    "free_cash_flow",
    "financial_currency"
]


def save_records(records):

    if not records:
        return 0

    column_names = ", ".join(COLUMNS)

    placeholders = ", ".join(
        f"%({column})s"
        for column in COLUMNS
    )

    updates = ",\n".join(
        f"""
        {column} = COALESCE(
            EXCLUDED.{column},
            historical_company_data.{column}
        )
        """
        for column in COLUMNS
        if column not in {
            "ticker",
            "fiscal_period_end"
        }
    )

    query = f"""
        INSERT INTO historical_company_data (
            {column_names},
            updated_at
        )

        VALUES (
            {placeholders},
            CURRENT_TIMESTAMP
        )

        ON CONFLICT (ticker, fiscal_period_end)

        DO UPDATE SET
            {updates},
            updated_at = CURRENT_TIMESTAMP
    """

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.executemany(
                query,
                records
            )

    return len(records)


# ============================================================
# PROCESS ONE TICKER
# ============================================================

def process_ticker(ticker):

    if STOP_EVENT.is_set():
        return ticker, "stopped", 0

    try:

        records = collect_historical_company(
            ticker
        )

        if not records:
            raise ValueError(
                "No quarterly records available"
            )

        saved = save_records(records)

        logger.info(
            "%s: Saved %s quarters",
            ticker,
            saved
        )

        return ticker, "success", saved

    except RateLimitError:

        STOP_EVENT.set()

        return ticker, "rate_limited", 0

    except Exception as error:

        logger.error(
            "%s failed: %s",
            ticker,
            error
        )

        return ticker, "failed", 0


# ============================================================
# PROCESS BATCH
# ============================================================

def process_batch(tickers):

    results = []

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                process_ticker,
                ticker
            ): ticker
            for ticker in tickers
        }

        for future in as_completed(futures):

            results.append(
                future.result()
            )

    return results


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Collect quarterly company history"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Number of stocks; 0 processes all"
    )

    args = parser.parse_args()

    if args.limit < 0:
        parser.error("--limit cannot be negative")

    limit = None if args.limit == 0 else args.limit

    start_time = time.time()

    tickers = load_tickers(limit)

    batches = list(
        create_batches(
            tickers,
            BATCH_SIZE
        )
    )

    successful = 0
    failed = []
    total_records = 0

    for index, batch in enumerate(
        batches,
        start=1
    ):

        if STOP_EVENT.is_set():
            break

        logger.info(
            "Processing batch %s/%s",
            index,
            len(batches)
        )

        results = process_batch(batch)

        for ticker, status, count in results:

            if status == "success":

                successful += 1
                total_records += count

            elif status == "failed":

                failed.append(ticker)

        if STOP_EVENT.is_set():

            logger.warning(
                "Rate limiting detected. Stopping."
            )

            break

        if index < len(batches):
            time.sleep(BATCH_DELAY)

    elapsed = time.time() - start_time

    failed_file = (
        DATA_DIR / "failed_historical_company.txt"
    )

    failed_file.write_text(
        "\n".join(failed) + ("\n" if failed else ""),
        encoding="utf-8"
    )

    print("\n" + "=" * 60)
    print("HISTORICAL COMPANY COLLECTION COMPLETE")
    print("=" * 60)

    print(f"Selected tickers: {len(tickers)}")
    print(f"Successful tickers: {successful}")
    print(f"Failed tickers: {len(failed)}")
    print(f"Quarterly records saved: {total_records}")
    print(f"Execution time: {elapsed:.2f} seconds")

    print("=" * 60)


if __name__ == "__main__":
    main()