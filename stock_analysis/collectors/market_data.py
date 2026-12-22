import math
from datetime import datetime, timezone

import pandas as pd
import yfinance as yf

from stock_analysis.database import get_connection

# =====================================================
# HELPER FUNCTIONS
# =====================================================

def clean_number(value):
    """Convert numeric values to valid Python numbers."""

    if value is None or pd.isna(value):
        return None

    number = float(value)

    if not math.isfinite(number):
        return None

    return number


def percentage_change(current, previous):
    """Calculate percentage change between two prices."""

    if current is None or previous is None or previous == 0:
        return None

    return ((current - previous) / previous) * 100


# =====================================================
# COLLECT MARKET DATA
# =====================================================

def collect_market_data(ticker_symbol):

    ticker_symbol = ticker_symbol.upper().strip()

    print(f"\nCollecting market data for {ticker_symbol}...")

    stock = yf.Ticker(ticker_symbol)

    info = stock.info

    history = stock.history(
        period="1y",
        interval="1d",
        auto_adjust=False
    )

    if history.empty:
        raise ValueError(
            f"No historical data found for {ticker_symbol}"
        )

    closes = history["Close"].dropna()

    if len(closes) < 2:
        raise ValueError(
            f"Insufficient price history for {ticker_symbol}"
        )

    # -------------------------------------------------
    # CURRENT MARKET PRICES
    # -------------------------------------------------

    current_price = clean_number(
        info.get("currentPrice")
    )

    if current_price is None:
        current_price = clean_number(closes.iloc[-1])

    previous_close = clean_number(
        info.get("previousClose")
    )

    if previous_close is None:
        previous_close = clean_number(closes.iloc[-2])

    price_change_percent = percentage_change(
        current_price,
        previous_close
    )

    # -------------------------------------------------
    # FIVE-DAY PRICE CHANGE
    # -------------------------------------------------

    price_change_5d_percent = None

    if len(closes) >= 6:
        price_change_5d_percent = percentage_change(
            clean_number(closes.iloc[-1]),
            clean_number(closes.iloc[-6])
        )

    # -------------------------------------------------
    # SIX-MONTH AVERAGE
    # -------------------------------------------------

    six_month_prices = closes.tail(126)

    average_price_6m = clean_number(
        six_month_prices.mean()
    )

    percent_vs_6m_avg = percentage_change(
        current_price,
        average_price_6m
    )

    # -------------------------------------------------
    # TRADING VOLUME
    # -------------------------------------------------

    volume = info.get("volume")

    average_volume_3m = info.get(
        "averageDailyVolume3Month"
    )

    relative_volume = None

    if volume is not None and average_volume_3m:
        relative_volume = (
            volume / average_volume_3m
        )

    # -------------------------------------------------
    # PRICE TIMESTAMP
    # -------------------------------------------------

    market_timestamp = info.get("regularMarketTime")

    price_timestamp = None

    if market_timestamp is not None:
        price_timestamp = datetime.fromtimestamp(
            market_timestamp,
            timezone.utc
        )

    # -------------------------------------------------
    # BUILD DATA RECORD
    # -------------------------------------------------

    market_data = {

        "ticker": ticker_symbol,

        "company_name": (
            info.get("longName")
            or info.get("shortName")
            or ticker_symbol
        ),

        "exchange": info.get("exchange"),
        "currency": info.get("currency"),

        "current_price": current_price,
        "previous_close": previous_close,

        "price_change_percent":
            price_change_percent,

        "price_change_5d_percent":
            price_change_5d_percent,

        "high_52w": clean_number(
            info.get("fiftyTwoWeekHigh")
        ),

        "low_52w": clean_number(
            info.get("fiftyTwoWeekLow")
        ),

        "volume": volume,

        "average_volume_3m":
            average_volume_3m,

        "relative_volume":
            relative_volume,

        "average_price_6m":
            average_price_6m,

        "percent_vs_6m_avg":
            percent_vs_6m_avg,

        "market_cap": info.get("marketCap"),

        "price_timestamp": price_timestamp
    }

    return market_data


# =====================================================
# SAVE DATA TO POSTGRESQL
# =====================================================

def save_market_data(data):

    query = """
        INSERT INTO current_market_data (

            ticker,
            company_name,
            exchange,
            currency,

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
            market_cap,

            price_timestamp,
            updated_at

        )

        VALUES (
            %(ticker)s,
            %(company_name)s,
            %(exchange)s,
            %(currency)s,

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
            %(market_cap)s,

            %(price_timestamp)s,
            CURRENT_TIMESTAMP
        )

        ON CONFLICT (ticker)

        DO UPDATE SET

            company_name = EXCLUDED.company_name,
            exchange = EXCLUDED.exchange,
            currency = EXCLUDED.currency,

            current_price = EXCLUDED.current_price,
            previous_close = EXCLUDED.previous_close,

            price_change_percent =
                EXCLUDED.price_change_percent,

            price_change_5d_percent =
                EXCLUDED.price_change_5d_percent,

            high_52w = EXCLUDED.high_52w,
            low_52w = EXCLUDED.low_52w,

            volume = EXCLUDED.volume,

            average_volume_3m =
                EXCLUDED.average_volume_3m,

            relative_volume =
                EXCLUDED.relative_volume,

            average_price_6m =
                EXCLUDED.average_price_6m,

            percent_vs_6m_avg =
                EXCLUDED.percent_vs_6m_avg,

            market_cap = EXCLUDED.market_cap,

            price_timestamp =
                EXCLUDED.price_timestamp,

            updated_at = CURRENT_TIMESTAMP;
    """

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute(query, data)

    print(
        f"Successfully saved {data['ticker']} to PostgreSQL."
    )


# =====================================================
# MAIN EXECUTION
# =====================================================

def main():

    ticker = "AAPL"

    try:

        data = collect_market_data(ticker)

        print("\nCollected Market Data")
        print("=" * 50)

        for key, value in data.items():
            print(f"{key}: {value}")

        save_market_data(data)

    except Exception as error:

        print(f"\nError processing {ticker}: {error}")


if __name__ == "__main__":
    main()