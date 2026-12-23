import argparse

from datetime import datetime, date, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import pandas_market_calendars as mcal


# ============================================================
# CONFIGURATION
# ============================================================

EASTERN = ZoneInfo("America/New_York")

NYSE = mcal.get_calendar("NYSE")


# ============================================================
# DATETIME HELPERS
# ============================================================

def normalize_datetime(value=None):
    """
    Return a timezone-aware datetime in US Eastern time.

    Naive datetime inputs are interpreted as Eastern.
    """

    if value is None:
        return datetime.now(EASTERN)

    if isinstance(value, date) and not isinstance(value, datetime):
        return datetime.combine(
            value,
            datetime.min.time(),
            tzinfo=EASTERN
        )

    if isinstance(value, str):
        value = datetime.fromisoformat(value)

    if not isinstance(value, datetime):
        raise TypeError(
            "Expected datetime, date, ISO datetime string, or None"
        )

    if value.tzinfo is None:
        value = value.replace(tzinfo=EASTERN)

    return value.astimezone(EASTERN)


# ============================================================
# SESSION SCHEDULE
# ============================================================

def get_session_schedule(day=None):
    """
    Return today's NYSE session open and close.

    Returns None on weekends and market holidays.
    """

    current = normalize_datetime(day)

    session_date = current.date()

    schedule = NYSE.schedule(
        start_date=session_date,
        end_date=session_date
    )

    if schedule.empty:
        return None

    row = schedule.iloc[0]

    market_open = row["market_open"].to_pydatetime()
    market_close = row["market_close"].to_pydatetime()

    return {
        "date": session_date,
        "open": market_open.astimezone(EASTERN),
        "close": market_close.astimezone(EASTERN)
    }


# ============================================================
# MARKET STATUS
# ============================================================

def is_trading_day(day=None):

    return get_session_schedule(day) is not None


def is_market_open(now=None):
    """
    Check regular NYSE trading hours.

    Early closes are handled by the exchange calendar.
    """

    current = normalize_datetime(now)

    session = get_session_schedule(current)

    if session is None:
        return False

    return (
        session["open"]
        <= current
        < session["close"]
    )


def is_market_closed(now=None):

    return not is_market_open(now)


def is_early_close(day=None):
    """
    Identify sessions closing before 4 PM Eastern.
    """

    session = get_session_schedule(day)

    if session is None:
        return False

    return (
        session["close"].hour < 16
    )


# ============================================================
# NEXT TRADING SESSION
# ============================================================

def next_trading_session(now=None):
    """
    Find the next NYSE trading session that has not started.
    """

    current = normalize_datetime(now)

    start_date = current.date()
    end_date = start_date + timedelta(days=30)

    schedule = NYSE.schedule(
        start_date=start_date,
        end_date=end_date
    )

    for session_date, row in schedule.iterrows():

        market_open = (
            row["market_open"]
            .to_pydatetime()
            .astimezone(EASTERN)
        )

        market_close = (
            row["market_close"]
            .to_pydatetime()
            .astimezone(EASTERN)
        )

        if market_open > current:

            return {
                "date": session_date.date(),
                "open": market_open,
                "close": market_close
            }

    return None


# ============================================================
# PREVIOUS TRADING SESSION
# ============================================================

def previous_trading_session(now=None):
    """
    Return the most recent completed trading session.
    """

    current = normalize_datetime(now)

    start_date = current.date() - timedelta(days=30)
    end_date = current.date()

    schedule = NYSE.schedule(
        start_date=start_date,
        end_date=end_date
    )

    previous = None

    for session_date, row in schedule.iterrows():

        market_close = (
            row["market_close"]
            .to_pydatetime()
            .astimezone(EASTERN)
        )

        if market_close <= current:

            previous = {
                "date": session_date.date(),
                "open": (
                    row["market_open"]
                    .to_pydatetime()
                    .astimezone(EASTERN)
                ),
                "close": market_close
            }

    return previous


# ============================================================
# DAILY COLLECTION ELIGIBILITY
# ============================================================

def should_run_daily_market(now=None, delay_minutes=90):
    """
    Return True once today's NYSE session has closed
    and the configured data-settlement delay has passed.
    """

    current = normalize_datetime(now)

    session = get_session_schedule(current)

    if session is None:
        return False

    eligible_at = (
        session["close"]
        + timedelta(minutes=delay_minutes)
    )

    return current >= eligible_at


# ============================================================
# INTRADAY COLLECTION ELIGIBILITY
# ============================================================

def should_run_intraday(now=None):

    return is_market_open(now)


# ============================================================
# MARKET STATUS SUMMARY
# ============================================================

def get_market_status(now=None):

    current = normalize_datetime(now)

    session = get_session_schedule(current)

    next_session = next_trading_session(current)

    previous_session = previous_trading_session(current)

    return {
        "current_time": current,
        "trading_day": session is not None,
        "market_open": is_market_open(current),
        "early_close": is_early_close(current),
        "session": session,
        "next_session": next_session,
        "previous_session": previous_session,
        "daily_collection_eligible":
            should_run_daily_market(current)
    }


# ============================================================
# COMMAND-LINE TEST
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="NYSE trading calendar"
    )

    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Optional ISO date or datetime"
    )

    args = parser.parse_args()

    status = get_market_status(args.date)

    print("\n" + "=" * 55)
    print("NYSE MARKET CALENDAR")
    print("=" * 55)

    print(f"Current time: {status['current_time']}")
    print(f"Trading day: {status['trading_day']}")
    print(f"Market open: {status['market_open']}")
    print(f"Early close: {status['early_close']}")

    if status["session"]:

        print(
            f"Session open: {status['session']['open']}"
        )

        print(
            f"Session close: {status['session']['close']}"
        )

    else:

        print("No trading session on this date")

    if status["next_session"]:

        print(
            f"Next session: "
            f"{status['next_session']['date']}"
        )

    if status["previous_session"]:

        print(
            f"Previous session: "
            f"{status['previous_session']['date']}"
        )

    print(
        "Daily collection eligible:",
        status["daily_collection_eligible"]
    )

    print("=" * 55)


if __name__ == "__main__":
    main()