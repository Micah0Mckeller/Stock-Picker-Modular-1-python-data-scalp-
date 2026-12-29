import argparse
import logging
import math
import random
import threading
import time

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date, time as dt_time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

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

BATCH_SIZE = 25
MAX_WORKERS = 2
BATCH_DELAY = 15

RATE_LIMIT_COOLDOWN_MINUTES = 120
FAILED_RETRY_MINUTES = 60
STALE_RUNNING_MINUTES = 60

EASTERN = ZoneInfo("America/New_York")

VALID_MODES = (
    "basic",
    "earnings",
    "financials"
)

STOP_EVENT = threading.Event()


# ============================================================
# LOGGING
# ============================================================

logger = logging.getLogger("company_data")
logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "company_data.log",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    logger.addHandler(console)
    logger.addHandler(file_handler)


# ============================================================
# CUSTOM EXCEPTIONS
# ============================================================

class CollectionError(Exception):
    pass


class RateLimitError(CollectionError):
    pass


class CollectionStopped(CollectionError):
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


def clean_integer(value):
    number = clean_number(value)

    if number is None:
        return None

    return int(number)


def clean_text(value):
    if value is None:
        return None

    text = str(value).strip()

    return text if text else None


def safe_divide(numerator, denominator):
    numerator = clean_number(numerator)
    denominator = clean_number(denominator)

    if numerator is None:
        return None

    if denominator is None or denominator == 0:
        return None

    return numerator / denominator


def statement_value(statement, row_name, column):
    if not isinstance(statement, pd.DataFrame):
        return None

    if statement.empty:
        return None

    if row_name not in statement.index:
        return None

    if column not in statement.columns:
        return None

    return clean_number(
        statement.loc[row_name, column]
    )


# ============================================================
# RATE LIMIT DETECTION
# ============================================================

def is_rate_limit_error(error):
    message = str(error).lower()

    indicators = (
        "rate limit",
        "ratelimit",
        "too many requests",
        "429"
    )

    return (
        type(error).__name__ == "YFRateLimitError"
        or any(
            indicator in message
            for indicator in indicators
        )
    )


def safe_fetch(stock, attribute, ticker):
    if STOP_EVENT.is_set():
        raise CollectionStopped("Collection stopped")

    try:
        value = getattr(stock, attribute)

        if value is None:
            return None

        if isinstance(value, pd.DataFrame) and value.empty:
            return None

        return value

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
# DATABASE QUEUE MANAGEMENT
# ============================================================

def recover_stale_running(mode):
    query = """
        UPDATE collection_status
        SET
            status = 'failed',
            last_error = 'Recovered interrupted collection',
            next_retry_at = CURRENT_TIMESTAMP,
            updated_at = CURRENT_TIMESTAMP
        WHERE collection_mode = %s
          AND status = 'running'
          AND last_attempt_at <
              CURRENT_TIMESTAMP - (%s * INTERVAL '1 minute')
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                query,
                (mode, STALE_RUNNING_MINUTES)
            )
            recovered = cursor.rowcount

    if recovered:
        logger.info(
            "Recovered %s interrupted records",
            recovered
        )


def load_pending_tickers(mode, limit=None, refresh=False):
    query = """
        SELECT ticker
        FROM collection_status
        WHERE collection_mode = %s
          AND (
              status IN ('pending', 'failed', 'rate_limited')
              OR (%s AND status = 'success')
          )
          AND (
              next_retry_at IS NULL
              OR next_retry_at <= CURRENT_TIMESTAMP
          )
        ORDER BY
            last_attempt_at NULLS FIRST,
            ticker
    """

    params = [mode, refresh]

    if limit is not None:
        query += " LIMIT %s"
        params.append(limit)

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()

    return [row[0] for row in rows]


def validate_ticker(ticker, mode):
    """
    Verify that a manually requested ticker exists
    and has a collection_status record for this mode.
    """
    query = """
        SELECT EXISTS (
            SELECT 1
            FROM current_market_data AS m
            JOIN collection_status AS s
                ON m.ticker = s.ticker
            WHERE m.ticker = %s
              AND s.collection_mode = %s
        )
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (ticker, mode))
            return cursor.fetchone()[0]


def mark_running(ticker, mode):
    query = """
        UPDATE collection_status
        SET
            status = 'running',
            last_attempt_at = CURRENT_TIMESTAMP,
            attempt_count = attempt_count + 1,
            last_error = NULL,
            updated_at = CURRENT_TIMESTAMP
        WHERE ticker = %s
          AND collection_mode = %s
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (ticker, mode))

            if cursor.rowcount != 1:
                raise CollectionError(
                    f"Missing collection status for {ticker}"
                )


def mark_failure(ticker, mode, error, rate_limited=False):
    cooldown = (
        RATE_LIMIT_COOLDOWN_MINUTES
        if rate_limited
        else FAILED_RETRY_MINUTES
    )

    status = (
        "rate_limited"
        if rate_limited
        else "failed"
    )

    query = """
        UPDATE collection_status
        SET
            status = %s,
            last_error = %s,
            next_retry_at =
                CURRENT_TIMESTAMP + (%s * INTERVAL '1 minute'),
            updated_at = CURRENT_TIMESTAMP
        WHERE ticker = %s
          AND collection_mode = %s
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                query,
                (
                    status,
                    str(error)[:2000],
                    cooldown,
                    ticker,
                    mode
                )
            )


# ============================================================
# BASIC COMPANY DATA
# ============================================================

def collect_basic(ticker):
    stock = yf.Ticker(ticker)

    info = safe_fetch(stock, "info", ticker)

    if not isinstance(info, dict) or not info:
        raise CollectionError(
            "Company information unavailable"
        )

    company_name = clean_text(
        info.get("longName")
    ) or clean_text(
        info.get("shortName")
    )

    record = {
        "ticker": ticker,
        "company_name": company_name,

        "sector": clean_text(info.get("sector")),
        "industry": clean_text(info.get("industry")),
        "country": clean_text(info.get("country")),
        "website": clean_text(info.get("website")),

        "employee_count": clean_integer(
            info.get("fullTimeEmployees")
        ),

        "financial_currency": clean_text(
            info.get("financialCurrency")
        ),

        "total_revenue": clean_number(
            info.get("totalRevenue")
        ),

        "net_income": clean_number(
            info.get("netIncomeToCommon")
        ),

        "profit_margin": clean_number(
            info.get("profitMargins")
        ),

        "revenue_growth_yoy": clean_number(
            info.get("revenueGrowth")
        ),

        "earnings_growth_yoy": clean_number(
            info.get("earningsGrowth")
        ),

        "total_debt": clean_number(
            info.get("totalDebt")
        ),

        "total_cash": clean_number(
            info.get("totalCash")
        ),

        "debt_to_equity": clean_number(
            info.get("debtToEquity")
        ),

        "return_on_equity": clean_number(
            info.get("returnOnEquity")
        ),

        "free_cash_flow": clean_number(
            info.get("freeCashflow")
        ),

        "operating_cash_flow": clean_number(
            info.get("operatingCashflow")
        ),

        "trailing_pe": clean_number(
            info.get("trailingPE")
        ),

        "forward_pe": clean_number(
            info.get("forwardPE")
        )
    }

    return record


# ============================================================
# EARNINGS DATA
# ============================================================

def get_estimate_row(data, period="0q"):
    if not isinstance(data, pd.DataFrame):
        return {}

    if period not in data.index:
        return {}

    return data.loc[period].to_dict()


def parse_earnings_date(calendar):
    if not isinstance(calendar, dict):
        return None

    earnings = calendar.get("Earnings Date")

    if not earnings:
        return None

    if isinstance(earnings, (list, tuple)):
        earnings = earnings[0] if earnings else None

    if earnings is None:
        return None

    if isinstance(earnings, datetime):
        if earnings.tzinfo is None:
            earnings = earnings.replace(tzinfo=EASTERN)
        return earnings

    if isinstance(earnings, date):
        return datetime.combine(
            earnings,
            dt_time.min,
            tzinfo=EASTERN
        )

    return None


def collect_earnings(ticker):
    stock = yf.Ticker(ticker)

    calendar = safe_fetch(stock, "calendar", ticker)
    earnings_estimates = safe_fetch(
        stock, "earnings_estimate", ticker
    )
    revenue_estimates = safe_fetch(
        stock, "revenue_estimate", ticker
    )
    eps_revisions = safe_fetch(
        stock, "eps_revisions", ticker
    )

    eps_row = get_estimate_row(earnings_estimates)
    revenue_row = get_estimate_row(revenue_estimates)
    revision_row = get_estimate_row(eps_revisions)

    if (
        not calendar
        and not eps_row
        and not revenue_row
        and not revision_row
    ):
        raise CollectionError(
            "No earnings information available"
        )

    return {
        "ticker": ticker,
        "next_earnings_date": parse_earnings_date(calendar),

        "earnings_date_is_estimate":
            calendar.get("Is Earnings Date Estimate")
            if isinstance(calendar, dict)
            else None,

        "estimated_eps": clean_number(eps_row.get("avg")),
        "estimated_eps_low": clean_number(eps_row.get("low")),
        "estimated_eps_high": clean_number(eps_row.get("high")),

        "eps_analyst_count": clean_integer(
            eps_row.get("numberOfAnalysts")
        ),

        "estimated_revenue": clean_number(
            revenue_row.get("avg")
        ),

        "estimated_revenue_low": clean_number(
            revenue_row.get("low")
        ),

        "estimated_revenue_high": clean_number(
            revenue_row.get("high")
        ),

        "revenue_analyst_count": clean_integer(
            revenue_row.get("numberOfAnalysts")
        ),

        "eps_revisions_up_7d": clean_integer(
            revision_row.get("upLast7days")
        ),

        "eps_revisions_down_7d": clean_integer(
            revision_row.get(
                "downLast7days",
                revision_row.get("downLast7Days")
            )
        ),

        "eps_revisions_up_30d": clean_integer(
            revision_row.get("upLast30days")
        ),

        "eps_revisions_down_30d": clean_integer(
            revision_row.get("downLast30days")
        ),

        "earnings_estimate_updated_at":
            datetime.now(timezone.utc)
    }


# ============================================================
# QUARTERLY FINANCIAL DATA
# ============================================================

def collect_financials(ticker):
    stock = yf.Ticker(ticker)

    statement = safe_fetch(
        stock,
        "quarterly_income_stmt",
        ticker
    )

    if not isinstance(statement, pd.DataFrame) or statement.empty:
        raise CollectionError(
            "Quarterly income statement unavailable"
        )

    latest_quarter = max(statement.columns)

    quarterly_revenue = statement_value(
        statement, "Total Revenue", latest_quarter
    )

    quarterly_net_income = statement_value(
        statement, "Net Income", latest_quarter
    )

    gross_profit = statement_value(
        statement, "Gross Profit", latest_quarter
    )

    operating_income = statement_value(
        statement, "Operating Income", latest_quarter
    )

    if (
        quarterly_revenue is None
        and quarterly_net_income is None
    ):
        raise CollectionError(
            "Quarterly financial values unavailable"
        )

    return {
        "ticker": ticker,
        "quarterly_revenue": quarterly_revenue,
        "quarterly_net_income": quarterly_net_income,

        "quarterly_profit_margin": safe_divide(
            quarterly_net_income,
            quarterly_revenue
        ),

        "gross_profit_margin": safe_divide(
            gross_profit,
            quarterly_revenue
        ),

        "operating_profit_margin": safe_divide(
            operating_income,
            quarterly_revenue
        ),

        "financial_data_as_of":
            pd.Timestamp(latest_quarter).date()
    }


# ============================================================
# MODE COLUMN DEFINITIONS
# ============================================================

MODE_COLUMNS = {
    "basic": [
        "sector",
        "industry",
        "country",
        "website",
        "employee_count",
        "financial_currency",
        "total_revenue",
        "net_income",
        "profit_margin",
        "revenue_growth_yoy",
        "earnings_growth_yoy",
        "total_debt",
        "total_cash",
        "debt_to_equity",
        "return_on_equity",
        "free_cash_flow",
        "operating_cash_flow",
        "trailing_pe",
        "forward_pe"
    ],

    "earnings": [
        "next_earnings_date",
        "earnings_date_is_estimate",
        "estimated_eps",
        "estimated_eps_low",
        "estimated_eps_high",
        "eps_analyst_count",
        "estimated_revenue",
        "estimated_revenue_low",
        "estimated_revenue_high",
        "revenue_analyst_count",
        "eps_revisions_up_7d",
        "eps_revisions_down_7d",
        "eps_revisions_up_30d",
        "eps_revisions_down_30d",
        "earnings_estimate_updated_at"
    ],

    "financials": [
        "quarterly_revenue",
        "quarterly_net_income",
        "quarterly_profit_margin",
        "gross_profit_margin",
        "operating_profit_margin",
        "financial_data_as_of"
    ]
}


# ============================================================
# TRANSACTIONAL DATABASE SAVE
# ============================================================

def save_company_record(record, mode):
    ticker = record["ticker"]
    company_name = record.get("company_name")

    columns = MODE_COLUMNS[mode]
    insert_columns = ["ticker"] + columns

    column_names = ", ".join(insert_columns)

    placeholders = ", ".join(
        f"%({column})s"
        for column in insert_columns
    )

    updates = ",\n".join(
        f"""
        {column} = COALESCE(
            EXCLUDED.{column},
            current_company_data.{column}
        )
        """
        for column in columns
    )

    query = f"""
        INSERT INTO current_company_data (
            {column_names},
            updated_at
        )
        VALUES (
            {placeholders},
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (ticker)
        DO UPDATE SET
            {updates},
            updated_at = CURRENT_TIMESTAMP
    """

    name_query = """
        UPDATE current_market_data
        SET company_name = %s
        WHERE ticker = %s
          AND (
              company_name IS NULL
              OR TRIM(company_name) = ''
              OR company_name = ticker
          )
    """

    status_query = """
        UPDATE collection_status
        SET
            status = 'success',
            last_success_at = CURRENT_TIMESTAMP,
            next_retry_at = NULL,
            last_error = NULL,
            updated_at = CURRENT_TIMESTAMP
        WHERE ticker = %s
          AND collection_mode = %s
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(query, record)

            if (
                mode == "basic"
                and company_name
                and company_name.strip().upper() != ticker.upper()
            ):
                cursor.execute(
                    name_query,
                    (company_name, ticker)
                )

            cursor.execute(
                status_query,
                (ticker, mode)
            )

            if cursor.rowcount != 1:
                raise CollectionError(
                    f"Missing collection status for {ticker}"
                )


# ============================================================
# COLLECT ONE STOCK
# ============================================================

def process_ticker(ticker, mode):
    if STOP_EVENT.is_set():
        return ticker, "stopped"

    try:
        mark_running(ticker, mode)

        if STOP_EVENT.is_set():
            raise CollectionStopped(
                "Collection stopped before request"
            )

        if mode == "basic":
            record = collect_basic(ticker)

        elif mode == "earnings":
            record = collect_earnings(ticker)

        elif mode == "financials":
            record = collect_financials(ticker)

        else:
            raise ValueError(
                f"Unsupported mode: {mode}"
            )

        save_company_record(record, mode)

        logger.info(
            "%s | %s | SUCCESS",
            ticker,
            mode
        )

        return ticker, "success"

    except RateLimitError as error:
        STOP_EVENT.set()

        mark_failure(
            ticker,
            mode,
            error,
            rate_limited=True
        )

        logger.error("%s | RATE LIMITED", ticker)
        return ticker, "rate_limited"

    except CollectionStopped:
        return ticker, "stopped"

    except Exception as error:
        mark_failure(ticker, mode, error)

        logger.error(
            "%s | FAILED | %s",
            ticker,
            error
        )

        return ticker, "failed"


# ============================================================
# PROCESS BATCH
# ============================================================

def process_batch(tickers, mode):
    results = {
        "success": 0,
        "failed": 0,
        "rate_limited": 0,
        "stopped": 0
    }

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                process_ticker,
                ticker,
                mode
            ): ticker
            for ticker in tickers
        }

        for future in as_completed(futures):
            ticker = futures[future]

            try:
                _, status = future.result()
                results[status] += 1

            except Exception as error:
                logger.error(
                    "%s: Unexpected worker error: %s",
                    ticker,
                    error
                )
                results["failed"] += 1

            if STOP_EVENT.is_set():
                for pending_future in futures:
                    pending_future.cancel()

    return results


# ============================================================
# MAIN EXECUTION
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="Collect Yahoo Finance company data"
    )

    parser.add_argument(
        "--mode",
        choices=VALID_MODES,
        required=True
    )

    parser.add_argument(
        "--ticker",
        type=str,
        help="Collect one specific ticker"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Maximum tickers; 0 means all eligible"
    )

    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Include previously successful records"
    )

    args = parser.parse_args()

    if args.limit < 0:
        parser.error("--limit cannot be negative")

    STOP_EVENT.clear()

    mode = args.mode

    limit = None if args.limit == 0 else args.limit

    start_time = time.time()

    logger.info(
        "Starting company collection | mode=%s",
        mode
    )

    if args.ticker:
        ticker = args.ticker.strip().upper()

        if not ticker:
            parser.error("--ticker cannot be empty")

        if not validate_ticker(ticker, mode):
            parser.error(
                f"{ticker} is missing from the ticker registry "
                f"or collection_status for mode {mode}"
            )

        tickers = [ticker]

    else:
        recover_stale_running(mode)

        tickers = load_pending_tickers(
            mode,
            limit,
            args.refresh
        )

    if not tickers:
        logger.info(
            "No eligible stocks for %s",
            mode
        )
        return

    batches = [
        tickers[i:i + BATCH_SIZE]
        for i in range(
            0,
            len(tickers),
            BATCH_SIZE
        )
    ]

    totals = {
        "success": 0,
        "failed": 0,
        "rate_limited": 0,
        "stopped": 0
    }

    for index, batch in enumerate(batches, start=1):
        if STOP_EVENT.is_set():
            break

        logger.info(
            "Processing batch %s/%s | %s stocks",
            index,
            len(batches),
            len(batch)
        )

        batch_start = time.time()

        results = process_batch(batch, mode)

        for status, count in results.items():
            totals[status] += count

        logger.info(
            "Batch %s completed in %.2f seconds",
            index,
            time.time() - batch_start
        )

        if STOP_EVENT.is_set():
            logger.warning(
                "Rate limit detected. Stopping further collection."
            )
            break

        if index < len(batches):
            delay = BATCH_DELAY + random.uniform(0, 3)
            time.sleep(delay)

    elapsed = time.time() - start_time

    print("\n" + "=" * 60)
    print("COMPANY DATA COLLECTION SUMMARY")
    print("=" * 60)

    print(f"Mode: {mode}")
    print(f"Eligible stocks: {len(tickers)}")
    print(f"Successful: {totals['success']}")
    print(f"Failed: {totals['failed']}")
    print(f"Rate limited: {totals['rate_limited']}")
    print(f"Stopped: {totals['stopped']}")
    print(f"Execution time: {elapsed:.2f} seconds")

    if STOP_EVENT.is_set():
        print(
            "\nCollection stopped because Yahoo Finance "
            "rate limiting was detected."
        )
        print(
            "Completed records are preserved in PostgreSQL."
        )

    print("=" * 60)


if __name__ == "__main__":
    main()