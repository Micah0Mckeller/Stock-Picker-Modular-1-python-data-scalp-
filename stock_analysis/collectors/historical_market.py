import argparse
import logging
import math
import time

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

BATCH_SIZE = 25
BATCH_DELAY = 5
MAX_RETRIES = 3

HISTORY_YEARS = 5
COMPLETED_QUARTERS = HISTORY_YEARS * 4

logger = logging.getLogger("historical_market")
logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "historical_market.log",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    logger.addHandler(console)
    logger.addHandler(file_handler)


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


def create_batches(items, batch_size):

    for index in range(0, len(items), batch_size):

        yield items[index:index + batch_size]


# ============================================================
# LOAD TICKERS FROM POSTGRESQL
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

    tickers = [row[0] for row in rows]

    logger.info(
        "Loaded %s stock tickers",
        len(tickers)
    )

    return tickers


# ============================================================
# DOWNLOAD HISTORICAL MARKET DATA
# ============================================================

def download_batch(tickers):

    # Extra history provides a preceding adjusted close
    # for the first retained quarter.
    #
    # Calendar-based dates are preferable to assuming
    # that every year contains exactly 252 trading days.

    today = pd.Timestamp.now(tz="UTC").date()

    start_date = (
        pd.Timestamp(today)
        - pd.DateOffset(
            years=HISTORY_YEARS,
            months=6
        )
    ).date()

    end_date = (
        pd.Timestamp(today)
        + pd.Timedelta(days=1)
    ).date()

    for attempt in range(1, MAX_RETRIES + 1):

        try:

            logger.info(
                "Downloading %s tickers | attempt %s",
                len(tickers),
                attempt
            )

            data = yf.download(
                tickers=tickers,
                start=start_date.isoformat(),
                end=end_date.isoformat(),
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
                    "Yahoo Finance returned no data"
                )

            return data

        except Exception as error:

            logger.warning(
                "Download attempt %s failed: %s",
                attempt,
                error
            )

            message = str(error).lower()

            if (
                "rate limit" in message
                or "too many requests" in message
                or "429" in message
            ):
                raise RuntimeError(
                    "Yahoo Finance rate limit encountered"
                ) from error

            if attempt < MAX_RETRIES:
                time.sleep(attempt * 3)

    raise RuntimeError(
        "Historical market download failed"
    )


# ============================================================
# EXTRACT INDIVIDUAL STOCK HISTORY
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
        subset=["Open", "High", "Low", "Close"]
    )

    if history.empty:
        return None

    return history.sort_index()


# ============================================================
# CALCULATE QUARTERLY RECORDS
# ============================================================

def calculate_quarterly_records(ticker, history):

    history = history.copy()

    # Convert index to date-only values.
    # This avoids timezone inconsistencies when grouping.
    dates = pd.to_datetime(history.index)

    if dates.tz is not None:
        dates = dates.tz_localize(None)

    history.index = dates

    history = history.sort_index()

    # Calendar-quarter grouping.
    history["quarter"] = history.index.to_period("Q")

    available_quarters = sorted(
        history["quarter"].unique()
    )

    if not available_quarters:
        return []

    current_quarter = pd.Timestamp.today().to_period("Q")

    completed = [
        quarter
        for quarter in available_quarters
        if quarter < current_quarter
    ]

    retained_quarters = completed[-COMPLETED_QUARTERS:]

    # Also retain the current partial quarter, if present.
    if current_quarter in available_quarters:
        retained_quarters.append(current_quarter)

    records = []

    for quarter in retained_quarters:

        quarter_data = history.loc[
            history["quarter"] == quarter
        ]

        if quarter_data.empty:
            continue

        quarter_data = quarter_data.sort_index()

        # ----------------------------------------------------
        # PERIOD DATES
        # ----------------------------------------------------

        period_start = quarter.start_time.date()
        period_end = quarter.end_time.date()

        # ----------------------------------------------------
        # OPENING AND CLOSING PRICES
        # ----------------------------------------------------

        opening_price = clean_number(
            quarter_data["Open"].iloc[0]
        )

        closing_price = clean_number(
            quarter_data["Close"].iloc[-1]
        )

        adjusted_closing_price = None

        if "Adj Close" in quarter_data.columns:

            adjusted_closing_price = clean_number(
                quarter_data["Adj Close"].iloc[-1]
            )

        # ----------------------------------------------------
        # HIGH AND LOW PRICES
        # ----------------------------------------------------

        highest_price = clean_number(
            quarter_data["High"].max()
        )

        lowest_price = clean_number(
            quarter_data["Low"].min()
        )

        highest_price_date = None
        lowest_price_date = None

        if highest_price is not None:

            highest_price_date = (
                quarter_data["High"].idxmax().date()
            )

        if lowest_price is not None:

            lowest_price_date = (
                quarter_data["Low"].idxmin().date()
            )

        # ----------------------------------------------------
        # AVERAGE CLOSING PRICE
        # ----------------------------------------------------

        average_price = clean_number(
            quarter_data["Close"].mean()
        )

        # ----------------------------------------------------
        # TOTAL QUARTERLY VOLUME
        # ----------------------------------------------------

        total_volume = clean_integer(
            quarter_data["Volume"].sum(min_count=1)
        )

        # ----------------------------------------------------
        # QUARTERLY PRICE CHANGE
        # ----------------------------------------------------

        # Compare the final close with the previous
        # quarter's final close, when available.

        previous_data = history.loc[
            history.index < quarter.start_time
        ]

        previous_close = None
        previous_adjusted_close = None

        if not previous_data.empty:

            previous_close = clean_number(
                previous_data["Close"].iloc[-1]
            )

            if "Adj Close" in previous_data.columns:

                previous_adjusted_close = clean_number(
                    previous_data["Adj Close"].iloc[-1]
                )

        price_change_percent = percentage_change(
            closing_price,
            previous_close
        )

        adjusted_return_percent = percentage_change(
            adjusted_closing_price,
            previous_adjusted_close
        )

        # ----------------------------------------------------
        # VALIDATE RECORD
        # ----------------------------------------------------

        if (
            opening_price is None
            or closing_price is None
            or opening_price <= 0
            or closing_price <= 0
        ):
            logger.warning(
                "%s: Invalid prices for %s",
                ticker,
                quarter
            )
            continue

        if (
            highest_price is not None
            and lowest_price is not None
            and highest_price < lowest_price
        ):
            logger.warning(
                "%s: Invalid price range for %s",
                ticker,
                quarter
            )
            continue

        # ----------------------------------------------------
        # BUILD DATABASE RECORD
        # ----------------------------------------------------

        record = {

            "ticker": ticker,

            "period_start": period_start,

            "period_end": period_end,

            "opening_price": opening_price,

            "closing_price": closing_price,

            "adjusted_closing_price":
                adjusted_closing_price,

            "highest_price": highest_price,

            "highest_price_date":
                highest_price_date,

            "lowest_price": lowest_price,

            "lowest_price_date":
                lowest_price_date,

            "average_price": average_price,

            "total_volume": total_volume,

            "price_change_percent":
                price_change_percent,

            "adjusted_return_percent":
                adjusted_return_percent
        }

        records.append(record)

    return records


# ============================================================
# POSTGRESQL UPSERT
# ============================================================

UPSERT_SQL = """
    INSERT INTO historical_market_data (

        ticker,
        period_start,
        period_end,

        opening_price,
        closing_price,
        adjusted_closing_price,

        highest_price,
        highest_price_date,

        lowest_price,
        lowest_price_date,

        average_price,
        total_volume,

        price_change_percent,
        adjusted_return_percent,

        updated_at

    )

    VALUES (

        %(ticker)s,
        %(period_start)s,
        %(period_end)s,

        %(opening_price)s,
        %(closing_price)s,
        %(adjusted_closing_price)s,

        %(highest_price)s,
        %(highest_price_date)s,

        %(lowest_price)s,
        %(lowest_price_date)s,

        %(average_price)s,
        %(total_volume)s,

        %(price_change_percent)s,
        %(adjusted_return_percent)s,

        CURRENT_TIMESTAMP

    )

    ON CONFLICT (ticker, period_start)

    DO UPDATE SET

        period_end = EXCLUDED.period_end,

        opening_price = EXCLUDED.opening_price,

        closing_price = EXCLUDED.closing_price,

        adjusted_closing_price =
            EXCLUDED.adjusted_closing_price,

        highest_price = EXCLUDED.highest_price,

        highest_price_date =
            EXCLUDED.highest_price_date,

        lowest_price = EXCLUDED.lowest_price,

        lowest_price_date =
            EXCLUDED.lowest_price_date,

        average_price = EXCLUDED.average_price,

        total_volume = EXCLUDED.total_volume,

        price_change_percent =
            EXCLUDED.price_change_percent,

        adjusted_return_percent =
            EXCLUDED.adjusted_return_percent,

        updated_at = CURRENT_TIMESTAMP;
"""


def save_records(records):

    if not records:
        return 0

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.executemany(
                UPSERT_SQL,
                records
            )

    logger.info(
        "Saved %s quarterly records",
        len(records)
    )

    return len(records)


# ============================================================
# PROCESS A BATCH
# ============================================================

def process_batch(tickers):

    data = download_batch(tickers)

    successful = []
    failed = []

    for ticker in tickers:

        try:

            history = extract_stock_history(
                data,
                ticker,
                len(tickers)
            )

            if history is None:

                raise ValueError(
                    "No usable historical data"
                )

            records = calculate_quarterly_records(
                ticker,
                history
            )

            if not records:

                raise ValueError(
                    "No valid quarterly records"
                )

            save_records(records)

            successful.append(ticker)

            logger.info(
                "%s: Saved %s quarters",
                ticker,
                len(records)
            )

        except Exception as error:

            logger.error(
                "%s failed: %s",
                ticker,
                error
            )

            failed.append(ticker)

    return successful, failed


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Collect five years of quarterly market data"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Number of tickers; 0 processes all"
    )

    args = parser.parse_args()

    if args.limit < 0:
        parser.error("--limit cannot be negative")

    limit = None if args.limit == 0 else args.limit

    start_time = time.time()

    tickers = load_tickers(limit)

    if not tickers:

        logger.warning("No tickers available")
        return

    batches = list(
        create_batches(
            tickers,
            BATCH_SIZE
        )
    )

    successful = []
    failed = []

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

        except Exception as error:

            logger.error(
                "Batch %s failed: %s",
                index,
                error
            )

            failed.extend(batch)

            if "rate limit" in str(error).lower():
                logger.error(
                    "Stopping collection due to rate limiting"
                )
                break

        if index < len(batches):
            time.sleep(BATCH_DELAY)

    failed = sorted(set(failed))
    successful = sorted(set(successful) - set(failed))

    elapsed = time.time() - start_time

    print("\n" + "=" * 60)
    print("HISTORICAL MARKET COLLECTION COMPLETE")
    print("=" * 60)

    print(f"Total selected tickers: {len(tickers)}")
    print(f"Successful: {len(successful)}")
    print(f"Failed: {len(failed)}")
    print(f"Execution time: {elapsed:.2f} seconds")

    failed_file = (
        DATA_DIR / "failed_historical_market.txt"
    )

    failed_file.write_text(
        "\n".join(failed) + ("\n" if failed else ""),
        encoding="utf-8"
    )

    if failed:
        print(f"Failed tickers saved to: {failed_file}")

    print("=" * 60)


if __name__ == "__main__":
    main()