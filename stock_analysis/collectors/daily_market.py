import argparse
import logging
import math
import time

from datetime import datetime, time as dt_time, timezone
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

BATCH_SIZE = 50
BATCH_DELAY = 3
MAX_RETRIES = 3

FAILED_RETRY_MINUTES = 60
STALE_RUNNING_MINUTES = 60

DOWNLOAD_PERIOD = "1y"
COLLECTION_MODE = "daily_market"

EASTERN = ZoneInfo("America/New_York")


# ============================================================
# LOGGING
# ============================================================

logger = logging.getLogger("daily_market")
logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "daily_market.log",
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


def is_rate_limit_error(error):

    message = str(error).lower()

    return (
        type(error).__name__ == "YFRateLimitError"
        or "rate limit" in message
        or "ratelimit" in message
        or "too many requests" in message
        or "429" in message
    )


# ============================================================
# HELPERS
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


def percentage_change(current, previous):

    current = clean_number(current)
    previous = clean_number(previous)

    if current is None or previous is None:
        return None

    if previous == 0:
        return None

    return ((current - previous) / previous) * 100


def create_batches(items, size):

    for index in range(0, len(items), size):
        yield items[index:index + size]


# ============================================================
# COLLECTION STATUS MANAGEMENT
# ============================================================

def initialize_status():

    query = """
        INSERT INTO collection_status (
            ticker,
            collection_mode,
            status
        )
        SELECT
            ticker,
            %s,
            'pending'
        FROM current_market_data
        ON CONFLICT (ticker, collection_mode)
        DO NOTHING
    """

    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (COLLECTION_MODE,))


def recover_stale_running():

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
                (
                    COLLECTION_MODE,
                    STALE_RUNNING_MINUTES
                )
            )

            recovered = cursor.rowcount

    if recovered:
        logger.info(
            "Recovered %s interrupted records",
            recovered
        )


def load_tickers(limit=None, refresh=False):

    query = """
        SELECT m.ticker
        FROM current_market_data AS m

        JOIN collection_status AS s
            ON m.ticker = s.ticker

        WHERE s.collection_mode = %s

          AND (
              s.status IN (
                  'pending',
                  'failed',
                  'rate_limited'
              )
              OR (
                  s.status = 'success'
                  AND (
                      %s
                      OR s.last_data_timestamp IS NULL
                      OR (
                          s.last_data_timestamp
                          AT TIME ZONE 'America/New_York'
                      )::DATE <
                      (
                          CURRENT_TIMESTAMP
                          AT TIME ZONE 'America/New_York'
                      )::DATE
                  )
              )
          )

          AND (
              s.next_retry_at IS NULL
              OR s.next_retry_at <= CURRENT_TIMESTAMP
          )

        ORDER BY
            s.last_attempt_at NULLS FIRST,
            m.ticker
    """

    params = [COLLECTION_MODE, refresh]

    if limit is not None:
        query += " LIMIT %s"
        params.append(limit)

    with get_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute(query, params)

            rows = cursor.fetchall()

    return [row[0] for row in rows]


def mark_running(ticker):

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

            cursor.execute(
                query,
                (ticker, COLLECTION_MODE)
            )


def mark_failure(ticker, error, rate_limited=False):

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
                    FAILED_RETRY_MINUTES,
                    ticker,
                    COLLECTION_MODE
                )
            )


# ============================================================
# DOWNLOAD MARKET HISTORY
# ============================================================

def download_batch(tickers):

    for attempt in range(1, MAX_RETRIES + 1):

        try:

            logger.info(
                "Downloading %s stocks | attempt %s",
                len(tickers),
                attempt
            )

            data = yf.download(
                tickers=tickers,
                period=DOWNLOAD_PERIOD,
                interval="1d",
                group_by="ticker",
                auto_adjust=False,
                actions=False,
                progress=False,
                threads=False,
                timeout=30
            )

            if data is None or data.empty:
                raise ValueError(
                    "Yahoo Finance returned empty data"
                )

            return data

        except Exception as error:

            if is_rate_limit_error(error):
                raise RateLimitError(str(error)) from error

            logger.warning(
                "Download attempt %s failed: %s",
                attempt,
                error
            )

            if attempt < MAX_RETRIES:
                time.sleep(attempt * 3)

    raise RuntimeError(
        "Historical market download failed"
    )


# ============================================================
# EXTRACT STOCK HISTORY
# ============================================================

def extract_stock_history(data, ticker, batch_size):

    if isinstance(data.columns, pd.MultiIndex):

        if ticker in data.columns.get_level_values(0):
            history = data[ticker].copy()

        elif ticker in data.columns.get_level_values(1):
            history = data.xs(
                ticker,
                axis=1,
                level=1
            ).copy()

        else:
            return None

    else:

        if batch_size != 1:
            return None

        history = data.copy()

    required = {
        "Open",
        "High",
        "Low",
        "Close",
        "Volume"
    }

    if not required.issubset(history.columns):
        return None

    history = history.dropna(
        subset=["Close"]
    )

    if history.empty:
        return None

    return history.sort_index()


# ============================================================
# CALCULATE MARKET INDICATORS
# ============================================================

def calculate_indicators(ticker, history):

    history = history.copy()

    dates = pd.to_datetime(history.index)

    if dates.tz is not None:
        dates = dates.tz_convert(EASTERN).tz_localize(None)

    history.index = dates

    # Exclude today's unfinished daily candle.
    # Today's candle is accepted after 5 PM Eastern.
    now_eastern = datetime.now(EASTERN)

    if now_eastern.time() < dt_time(17, 0):

        history = history.loc[
            history.index.date < now_eastern.date()
        ]

    if history.empty:
        raise ValueError(
            "No completed daily candles"
        )

    closes = history["Close"].dropna()

    highs = history["High"].dropna()
    lows = history["Low"].dropna()
    volumes = history["Volume"].dropna()

    if len(closes) < 2:
        raise ValueError(
            "Insufficient historical closing prices"
        )

    current_price = clean_number(
        closes.iloc[-1]
    )

    previous_close = clean_number(
        closes.iloc[-2]
    )

    price_change_percent = percentage_change(
        current_price,
        previous_close
    )

    price_change_5d_percent = None

    if len(closes) >= 6:

        price_change_5d_percent = percentage_change(
            closes.iloc[-1],
            closes.iloc[-6]
        )

    average_price_6m = clean_number(
        closes.tail(126).mean()
    )

    percent_vs_6m_avg = percentage_change(
        current_price,
        average_price_6m
    )

    high_52w = clean_number(
        highs.max()
    )

    low_52w = clean_number(
        lows.min()
    )

    volume = (
        clean_integer(volumes.iloc[-1])
        if not volumes.empty
        else None
    )

    average_volume_3m = (
        clean_integer(volumes.tail(63).mean())
        if not volumes.empty
        else None
    )

    relative_volume = None

    if average_volume_3m and volume is not None:
        relative_volume = volume / average_volume_3m

    # The daily candle represents a trading session,
    # not an exact intraday quote.
    observation_date = closes.index[-1].date()

    # Use 4 PM Eastern as the regular-session close marker.
    # This is a session reference, not a verified last-trade time.
    observation_timestamp = datetime.combine(
        observation_date,
        dt_time(16, 0),
        tzinfo=EASTERN
    )

    return {
        "ticker": ticker,
        "company_name": ticker,

        "current_price": current_price,
        "previous_close": previous_close,
        "price_change_percent": price_change_percent,
        "price_change_5d_percent": price_change_5d_percent,

        "high_52w": high_52w,
        "low_52w": low_52w,

        "volume": volume,
        "average_volume_3m": average_volume_3m,
        "relative_volume": relative_volume,

        "average_price_6m": average_price_6m,
        "percent_vs_6m_avg": percent_vs_6m_avg,

        "observation_timestamp": observation_timestamp
    }


# ============================================================
# TRANSACTIONAL DATABASE UPSERT
# ============================================================

UPSERT_SQL = """
    INSERT INTO current_market_data (
        ticker,
        company_name,
        current_price,
        previous_close,
        price_change_percent,
        price_change_5d_percent,
        high_52w,
        low_52w,
        volume,
        average_volume_3m,
        relative_volume,
        average_price_6m,
        percent_vs_6m_avg,
        updated_at
    )
    VALUES (
        %(ticker)s,
        %(company_name)s,
        %(current_price)s,
        %(previous_close)s,
        %(price_change_percent)s,
        %(price_change_5d_percent)s,
        %(high_52w)s,
        %(low_52w)s,
        %(volume)s,
        %(average_volume_3m)s,
        %(relative_volume)s,
        %(average_price_6m)s,
        %(percent_vs_6m_avg)s,
        CURRENT_TIMESTAMP
    )

    ON CONFLICT (ticker)

    DO UPDATE SET

        -- Intraday collector owns current quote fields.
        -- Daily collector owns long-term indicators.

        price_change_5d_percent =
            EXCLUDED.price_change_5d_percent,

        high_52w =
            EXCLUDED.high_52w,

        low_52w =
            EXCLUDED.low_52w,

        average_volume_3m =
            EXCLUDED.average_volume_3m,

        average_price_6m =
            EXCLUDED.average_price_6m,

        percent_vs_6m_avg =
            EXCLUDED.percent_vs_6m_avg,

        updated_at = CURRENT_TIMESTAMP;
"""


STATUS_SUCCESS_SQL = """
    UPDATE collection_status
    SET
        status = 'success',
        last_success_at = CURRENT_TIMESTAMP,
        last_data_timestamp = %s,
        next_retry_at = NULL,
        last_error = NULL,
        updated_at = CURRENT_TIMESTAMP
    WHERE ticker = %s
      AND collection_mode = %s
"""


def save_record(record):

    ticker = record["ticker"]

    # Market update and status update commit together.
    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                UPSERT_SQL,
                record
            )

            cursor.execute(
                STATUS_SUCCESS_SQL,
                (
                    record["observation_timestamp"],
                    ticker,
                    COLLECTION_MODE
                )
            )

            if cursor.rowcount != 1:
                raise RuntimeError(
                    f"Missing collection status for {ticker}"
                )


# ============================================================
# PROCESS BATCH
# ============================================================

def process_batch(tickers):

    successful = []
    failed = []

    # Record attempts before downloading.
    for ticker in tickers:
        mark_running(ticker)

    try:
        data = download_batch(tickers)

    except RateLimitError as error:

        for ticker in tickers:
            mark_failure(
                ticker,
                error,
                rate_limited=True
            )

        raise

    except Exception as error:

        for ticker in tickers:
            mark_failure(ticker, error)
            failed.append(ticker)

        return successful, failed

    for ticker in tickers:

        try:

            history = extract_stock_history(
                data,
                ticker,
                len(tickers)
            )

            if history is None:
                raise ValueError(
                    "No valid historical data"
                )

            record = calculate_indicators(
                ticker,
                history
            )

            save_record(record)

            successful.append(ticker)

            logger.info(
                "%s updated successfully",
                ticker
            )

        except Exception as error:

            logger.error(
                "%s failed: %s",
                ticker,
                error
            )

            mark_failure(ticker, error)

            failed.append(ticker)

    return successful, failed


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Daily market collection with status tracking"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=50,
        help="Number of tickers; 0 means all"
    )

    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Include previously successful records"
    )

    args = parser.parse_args()

    if args.limit < 0:
        parser.error("--limit cannot be negative")

    limit = None if args.limit == 0 else args.limit

    start_time = time.time()

    initialize_status()
    recover_stale_running()

    tickers = load_tickers(
        limit=limit,
        refresh=args.refresh
    )

    if not tickers:
        logger.info("No eligible stocks")
        return

    batches = list(
        create_batches(tickers, BATCH_SIZE)
    )

    successful = []
    failed = []

    rate_limited = False

    for index, batch in enumerate(
        batches,
        start=1
    ):

        logger.info(
            "Processing batch %s/%s",
            index,
            len(batches)
        )

        try:

            batch_success, batch_failed = process_batch(
                batch
            )

            successful.extend(batch_success)
            failed.extend(batch_failed)

        except RateLimitError:

            rate_limited = True

            logger.error(
                "Rate limiting detected. Stopping collection."
            )

            break

        if index < len(batches):
            time.sleep(BATCH_DELAY)

    elapsed = time.time() - start_time

    failed = sorted(set(failed))
    successful = sorted(set(successful) - set(failed))

    failed_file = DATA_DIR / "failed_daily_tickers.txt"

    failed_file.write_text(
        "\n".join(failed) + ("\n" if failed else ""),
        encoding="utf-8"
    )

    print("\n" + "=" * 60)
    print("DAILY MARKET COLLECTION COMPLETE")
    print("=" * 60)

    print(f"Selected tickers: {len(tickers)}")
    print(f"Successful: {len(successful)}")
    print(f"Failed: {len(failed)}")
    print(f"Rate limited: {rate_limited}")
    print(f"Execution time: {elapsed:.2f} seconds")

    print("=" * 60)


if __name__ == "__main__":
    main()