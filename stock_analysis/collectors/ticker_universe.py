import csv
import io
import logging
import re
import time

from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError


# =====================================================
# CONFIGURATION
# =====================================================

BASE_DIR = Path(__file__).resolve().parents[1]

DATA_DIR = BASE_DIR / "data"

OUTPUT_FILE = DATA_DIR / "us_tickers.txt"

NASDAQ_URL = (
    "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
)

OTHER_URL = (
    "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"
)

# N = NYSE
# A = NYSE American
ALLOWED_EXCHANGES = {"N", "A"}

REQUEST_TIMEOUT = 30
MAX_RETRIES = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# =====================================================
# DOWNLOAD SYMBOL DIRECTORY
# =====================================================

def download_directory(url):

    for attempt in range(1, MAX_RETRIES + 1):

        try:

            logger.info(
                f"Downloading directory (attempt {attempt})"
            )

            request = Request(
                url,
                headers={
                    "User-Agent": "Mozilla/5.0"
                }
            )

            with urlopen(
                request,
                timeout=REQUEST_TIMEOUT
            ) as response:

                content = response.read().decode(
                    "utf-8-sig"
                )

            if not content.strip():
                raise ValueError("Downloaded file is empty")

            return content

        except (URLError, HTTPError, TimeoutError, ValueError) as error:

            logger.warning(
                f"Download attempt failed: {error}"
            )

            if attempt < MAX_RETRIES:
                time.sleep(attempt * 3)

    raise RuntimeError(
        f"Failed to download directory: {url}"
    )


# =====================================================
# PARSE DIRECTORY
# =====================================================

def parse_directory(content):

    reader = csv.DictReader(
        io.StringIO(content),
        delimiter="|"
    )

    if not reader.fieldnames:
        raise ValueError("Directory has no header")

    rows = []

    for row in reader:

        first_value = next(
            iter(row.values()),
            ""
        )

        if first_value and str(first_value).startswith(
            "File Creation Time"
        ):
            continue

        rows.append(row)

    return rows


# =====================================================
# SECURITY FILTER
# =====================================================

EXCLUDED_PATTERNS = [
    r"\bETF\b",
    r"\bETN\b",
    r"\bEXCHANGE.TRADED\b",
    r"\bWARRANTS?\b",
    r"\bRIGHTS?\b",
    r"\bPREFERRED\b",
    r"\bPREFERENCE\b",
    r"\bDEPOSITARY SHARES\b",
    r"\bDEPOSITORY SHARES\b",
    r"\bUNITS?\b",
    r"\bNOTES?\b",
    r"\bBONDS?\b",
    r"\bDEBENTURES?\b",
    r"\bTRUST PREFERRED\b",
    r"\bCLOSED.END FUND\b",
    r"\bMUTUAL FUND\b",
    r"\bNEXTSHARES\b"
]


def is_common_stock(name):

    if not name:
        return False

    name = name.upper()

    for pattern in EXCLUDED_PATTERNS:

        if re.search(pattern, name):
            return False

    return True


# =====================================================
# NORMALIZE YAHOO FINANCE SYMBOLS
# =====================================================

def normalize_ticker(symbol):

    if not symbol:
        return None

    symbol = symbol.strip().upper()

    # Exclude preferred share and special security suffixes
    if "$" in symbol:
        return None

    # Convert class-share notation:
    # BRK.B -> BRK-B
    symbol = symbol.replace(".", "-")

    # Reject unsupported symbol characters
    if not re.fullmatch(r"[A-Z0-9-]+", symbol):
        return None

    return symbol


# =====================================================
# NASDAQ STOCKS
# =====================================================

def get_nasdaq_stocks():

    content = download_directory(NASDAQ_URL)

    rows = parse_directory(content)

    required = {
        "Symbol",
        "Security Name",
        "Test Issue",
        "ETF"
    }

    if rows and not required.issubset(rows[0]):
        raise ValueError("Unexpected Nasdaq directory format")

    tickers = set()

    for row in rows:

        if row.get("Test Issue") != "N":
            continue

        if row.get("ETF") != "N":
            continue

        name = row.get("Security Name", "")

        if not is_common_stock(name):
            continue

        symbol = normalize_ticker(
            row.get("Symbol")
        )

        if symbol:
            tickers.add(symbol)

    logger.info(
        f"Nasdaq candidate stocks: {len(tickers)}"
    )

    return tickers


# =====================================================
# NYSE AND NYSE AMERICAN STOCKS
# =====================================================

def get_other_stocks():

    content = download_directory(OTHER_URL)

    rows = parse_directory(content)

    required = {
        "ACT Symbol",
        "Security Name",
        "Exchange",
        "ETF",
        "Test Issue"
    }

    if rows and not required.issubset(rows[0]):
        raise ValueError("Unexpected other-listed directory format")

    tickers = set()

    for row in rows:

        if row.get("Exchange") not in ALLOWED_EXCHANGES:
            continue

        if row.get("Test Issue") != "N":
            continue

        if row.get("ETF") != "N":
            continue

        name = row.get("Security Name", "")

        if not is_common_stock(name):
            continue

        symbol = normalize_ticker(
            row.get("ACT Symbol")
        )

        if symbol:
            tickers.add(symbol)

    logger.info(
        f"NYSE/NYSE American candidate stocks: {len(tickers)}"
    )

    return tickers


# =====================================================
# SAVE TICKERS
# =====================================================

def save_tickers(tickers):

    DATA_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    # Write to a temporary file first.
    # This prevents partially written ticker lists.
    temporary_file = OUTPUT_FILE.with_suffix(".tmp")

    with open(
        temporary_file,
        "w",
        encoding="utf-8"
    ) as file:

        for ticker in sorted(tickers):
            file.write(f"{ticker}\n")

    temporary_file.replace(OUTPUT_FILE)

    logger.info(
        f"Saved {len(tickers)} tickers to {OUTPUT_FILE}"
    )


# =====================================================
# MAIN EXECUTION
# =====================================================

def main():

    logger.info(
        "Starting U.S. stock universe collection"
    )

    start_time = time.time()

    try:

        nasdaq_tickers = get_nasdaq_stocks()

        other_tickers = get_other_stocks()

        all_tickers = (
            nasdaq_tickers | other_tickers
        )

        if not all_tickers:
            raise ValueError(
                "No stock tickers were collected"
            )

        save_tickers(all_tickers)

        elapsed = time.time() - start_time

        print("\n" + "=" * 50)
        print("U.S. STOCK UNIVERSE COMPLETE")
        print("=" * 50)

        print(
            f"Nasdaq stocks: {len(nasdaq_tickers)}"
        )

        print(
            f"NYSE/NYSE American stocks: {len(other_tickers)}"
        )

        print(
            f"Total unique tickers: {len(all_tickers)}"
        )

        print(
            f"Execution time: {elapsed:.2f} seconds"
        )

        print(
            f"Saved to: {OUTPUT_FILE}"
        )

        print("=" * 50)

    except Exception as error:

        logger.error(
            f"Ticker collection failed: {error}"
        )

        raise


if __name__ == "__main__":
    main()