import argparse
import logging
import math
import time

from datetime import datetime, time as dt_time, timedelta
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

COLLECTION_MODE = "intraday_market"

BATCH_SIZE = 50
BATCH_DELAY = 3
MAX_RETRIES = 3

DOWNLOAD_PERIOD = "5d"
DOWNLOAD_INTERVAL = "5m"

FAILED_RETRY_MINUTES = 60
RATE_LIMIT_RETRY_MINUTES = 120
STALE_RUNNING_MINUTES = 60

REFRESH_MINUTES = 30
MAX_OBSERVATION_AGE_MINUTES = 45

EASTERN = ZoneInfo("America/New_York")


# ============================================================
# LOGGING
# ============================================================

logger = logging.getLogger("intraday_market")
logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "intraday_market.log",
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


class StaleDataError(Exception):
    pass


# ============================================================
# HELPER FUNCTIONS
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
# MARKET HOURS
# ============================================================

def is_regular_market_hours():

    now = datetime.now(EASTERN)

    if now.weekday() >= 5:
        return False

    return (
        dt_time(9, 30)
        <= now.time()
        < dt_time(16, 0)
    )


# ============================================================
# COLLECTION STATUS INITIALIZATION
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

            cursor.execute(
                query,
                (COLLECTION_MODE,)
            )


# ============================================================
# RECOVER INTERRUPTED COLLECTIONS
# ============================================================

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

          AND (
              last_attempt_at IS NULL
              OR last_attempt_at <
                  CURRENT_TIMESTAMP -
                  (%s * INTERVAL '1 minute')
          )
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


# ============================================================
# LOAD ELIGIBLE TICKERS
# ============================================================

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
                      OR s.last_success_at IS NULL
                      OR s.last_success_at <
                          CURRENT_TIMESTAMP -
                          (%s * INTERVAL '1 minute')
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

    params = [
        COLLECTION_MODE,
        refresh,
        REFRESH_MINUTES
    ]

    if limit is not None:

        query += " LIMIT %s"

        params.append(limit)

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                query,
                params
            )

            rows = cursor.fetchall()

    return [row[0] for row in rows]


# ============================================================
# MARK COLLECTION RUNNING
# ============================================================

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

            if cursor.rowcount != 1:
                raise RuntimeError(
                    f"Missing collection status for {ticker}"
                )


# ============================================================
# MARK COLLECTION FAILED
# ============================================================

def mark_failure(ticker, error, rate_limited=False):

    status = (
        "rate_limited"
        if rate_limited
        else "failed"
    )

    retry_minutes = (
        RATE_LIMIT_RETRY_MINUTES
        if rate_limited
        else FAILED_RETRY_MINUTES
    )

    query = """
        UPDATE collection_status

        SET
            status = %s,

            last_error = %s,

            next_retry_at =
                CURRENT_TIMESTAMP +
                (%s * INTERVAL '1 minute'),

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
                    retry_minutes,
                    ticker,
                    COLLECTION_MODE
                )
            )


# ============================================================
# DOWNLOAD INTRADAY DATA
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
                interval=DOWNLOAD_INTERVAL,
                group_by="ticker",
                auto_adjust=False,
                prepost=False,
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

                raise RateLimitError(
                    str(error)
                ) from error

            logger.warning(
                "Download attempt %s failed: %s",
                attempt,
                error
            )

            if attempt < MAX_RETRIES:
                time.sleep(attempt * 3)

    raise RuntimeError(
        "Intraday download failed after retries"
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
# CALCULATE INTRADAY INDICATORS
# ============================================================

def calculate_indicators(ticker, history, live_mode=True):

    if history.index.tz is None:

        raise ValueError(
            "Intraday timestamps lack timezone information"
        )

    history = history.tz_convert(EASTERN)

    now = pd.Timestamp.now(tz=EASTERN)

    # Yahoo candle timestamps represent candle starts.
    # Use only completed five-minute candles.
    candle_end = (
        history.index
        + pd.Timedelta(minutes=5)
    )

    history = history.loc[
        candle_end <= now
    ]

    # Regular trading session only.
    regular_mask = [
        dt_time(9, 30) <= timestamp.time() < dt_time(16, 0)
        for timestamp in history.index
    ]

    history = history.loc[regular_mask]

    if history.empty:

        raise ValueError(
            "No completed regular-session candles"
        )

    session_dates = history.index.date

    latest_session = max(session_dates)

    current_session = history.loc[
        session_dates == latest_session
    ]

    previous_sessions = history.loc[
        session_dates < latest_session
    ]

    if current_session.empty:

        raise ValueError(
            "Current session has no valid candles"
        )

    if previous_sessions.empty:

        raise ValueError(
            "Previous session unavailable"
        )

    # --------------------------------------------------------
    # CURRENT PRICE
    # --------------------------------------------------------

    latest_candle = current_session.iloc[-1]

    current_price = clean_number(
        latest_candle["Close"]
    )

    previous_close = clean_number(
        previous_sessions["Close"].iloc[-1]
    )

    if current_price is None or current_price <= 0:

        raise ValueError(
            "Invalid current market price"
        )

    if previous_close is None or previous_close <= 0:

        raise ValueError(
            "Invalid previous closing price"
        )

    price_change_percent = percentage_change(
        current_price,
        previous_close
    )

    # --------------------------------------------------------
    # CUMULATIVE SESSION VOLUME
    # --------------------------------------------------------

    daily_volume = clean_number(
        current_session["Volume"].sum(min_count=1)
    )

    volume = (
        int(daily_volume)
        if daily_volume is not None
        and daily_volume >= 0
        else None
    )

    # --------------------------------------------------------
    # PRICE OBSERVATION TIMESTAMP
    # --------------------------------------------------------

    latest_candle_start = current_session.index[-1]

    observation_timestamp = (
        latest_candle_start.to_pydatetime()
    )

    age_minutes = (
        now - latest_candle_start
    ).total_seconds() / 60

    if live_mode and age_minutes > MAX_OBSERVATION_AGE_MINUTES:

        raise StaleDataError(
            f"Observation is {age_minutes:.1f} minutes old"
        )

    # --------------------------------------------------------
    # BUILD RECORD
    # --------------------------------------------------------

    return {
        "ticker": ticker,

        # Separate parameter avoids VARCHAR/TEXT
        # inference conflicts in PostgreSQL.
        "company_name": ticker,

        "current_price": current_price,

        "previous_close": previous_close,

        "price_change_percent":
            price_change_percent,

        "volume": volume,

        "observation_timestamp":
            observation_timestamp
    }


# ============================================================
# TRANSACTIONAL DATABASE UPDATE
# ============================================================

UPSERT_SQL = """
    INSERT INTO current_market_data (
        ticker,
        company_name,
        current_price,
        previous_close,
        price_change_percent,
        volume,
        price_timestamp,
        updated_at
    )

    VALUES (
        %(ticker)s,
        %(company_name)s,
        %(current_price)s,
        %(previous_close)s,
        %(price_change_percent)s,
        %(volume)s,
        %(observation_timestamp)s,
        CURRENT_TIMESTAMP
    )

    ON CONFLICT (ticker)

    DO UPDATE SET

        current_price =
            EXCLUDED.current_price,

        previous_close =
            EXCLUDED.previous_close,

        price_change_percent =
            EXCLUDED.price_change_percent,

        volume =
            EXCLUDED.volume,

        relative_volume =
            CASE
                WHEN current_market_data.average_volume_3m > 0
                     AND EXCLUDED.volume IS NOT NULL
                THEN
                    EXCLUDED.volume::NUMERIC /
                    current_market_data.average_volume_3m
                ELSE NULL
            END,

        price_timestamp =
            EXCLUDED.price_timestamp,

        updated_at =
            CURRENT_TIMESTAMP

    WHERE
        current_market_data.price_timestamp IS NULL

        OR EXCLUDED.price_timestamp >
           current_market_data.price_timestamp

    RETURNING ticker;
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

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                UPSERT_SQL,
                record
            )

            updated_row = cursor.fetchone()

            # The UPSERT may skip an observation that is
            # older than the price already stored.
            if updated_row is None:

                return False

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

    return True


# ============================================================
# MARK UNCHANGED OBSERVATIONS
# ============================================================

def mark_unchanged(ticker, observation_timestamp):

    query = """
        UPDATE collection_status

        SET
            status = 'success',

            last_success_at = CURRENT_TIMESTAMP,

            last_data_timestamp =
                GREATEST(
                    COALESCE(
                        last_data_timestamp,
                        %s
                    ),
                    %s
                ),

            next_retry_at = NULL,

            last_error = NULL,

            updated_at = CURRENT_TIMESTAMP

        WHERE ticker = %s
          AND collection_mode = %s
    """

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                query,
                (
                    observation_timestamp,
                    observation_timestamp,
                    ticker,
                    COLLECTION_MODE
                )
            )


# ============================================================
# PROCESS BATCH
# ============================================================

def process_batch(tickers, live_mode=True):

    successful = []
    unchanged = []
    failed = []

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

            mark_failure(
                ticker,
                error
            )

            failed.append(ticker)

        return successful, unchanged, failed

    for ticker in tickers:

        try:

            history = extract_stock_history(
                data,
                ticker,
                len(tickers)
            )

            if history is None:

                raise ValueError(
                    "No valid intraday history"
                )

            record = calculate_indicators(
                ticker,
                history,
                live_mode=live_mode
            )

            updated = save_record(record)

            if updated:

                successful.append(ticker)

                logger.info(
                    "%s: Updated",
                    ticker
                )

            else:

                mark_unchanged(
                    ticker,
                    record["observation_timestamp"]
                )

                unchanged.append(ticker)

                logger.info(
                    "%s: Existing observation is newer",
                    ticker
                )

        except Exception as error:

            logger.error(
                "%s failed: %s",
                ticker,
                error
            )

            mark_failure(
                ticker,
                error
            )

            failed.append(ticker)

    return successful, unchanged, failed


# ============================================================
# MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Intraday market collection with status tracking"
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

    parser.add_argument(
        "--test",
        action="store_true",
        help="Allow testing with older market observations"
    )

    args = parser.parse_args()

    if args.limit < 0:

        parser.error(
            "--limit cannot be negative"
        )

    live_mode = not args.test

    if live_mode and not is_regular_market_hours():

        logger.info(
            "Outside regular U.S. market hours. "
            "Skipping live collection."
        )

        return

    limit = (
        None
        if args.limit == 0
        else args.limit
    )

    start_time = time.time()

    initialize_status()
    recover_stale_running()

    tickers = load_tickers(
        limit=limit,
        refresh=args.refresh
    )

    if not tickers:

        logger.info(
            "No eligible tickers for collection"
        )

        return

    batches = list(
        create_batches(
            tickers,
            BATCH_SIZE
        )
    )

    successful = []
    unchanged = []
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

        batch_start = time.time()

        try:

            batch_success, batch_unchanged, batch_failed = (
                process_batch(
                    batch,
                    live_mode=live_mode
                )
            )

            successful.extend(batch_success)
            unchanged.extend(batch_unchanged)
            failed.extend(batch_failed)

        except RateLimitError:

            rate_limited = True

            logger.error(
                "Yahoo Finance rate limiting detected. "
                "Stopping collection."
            )

            break

        logger.info(
            "Batch %s completed in %.2f seconds",
            index,
            time.time() - batch_start
        )

        if index < len(batches):
            time.sleep(BATCH_DELAY)

    elapsed = time.time() - start_time

    failed = sorted(set(failed))
    successful = sorted(set(successful) - set(failed))
    unchanged = sorted(set(unchanged) - set(failed))

    failed_file = (
        DATA_DIR / "failed_intraday_tickers.txt"
    )

    failed_file.write_text(
        "\n".join(failed) + ("\n" if failed else ""),
        encoding="utf-8"
    )

    print("\n" + "=" * 60)
    print("INTRADAY MARKET COLLECTION COMPLETE")
    print("=" * 60)

    print(f"Selected tickers: {len(tickers)}")
    print(f"Updated: {len(successful)}")
    print(f"Unchanged: {len(unchanged)}")
    print(f"Failed: {len(failed)}")
    print(f"Rate limited: {rate_limited}")
    print(f"Execution time: {elapsed:.2f} seconds")

    print("=" * 60)


if __name__ == "__main__":
    main()