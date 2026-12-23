# Stock Picker Modular

Stock Picker Modular is a Python stock-data collection system that retrieves U.S. equity market and company data from Yahoo Finance, stores it in PostgreSQL, tracks collection status, and schedules recurring collections around the NYSE trading calendar.

> **Not investment advice:** This project collects and stores financial data for research or development. It does not verify data accuracy or provide investment recommendations.

## Features

- Builds a filtered U.S. common-stock universe
- Excludes test issues, ETFs, warrants, rights, preferred shares, funds, trusts, bonds, units, and other non-common-stock categories
- Runs intraday market collection while the regular NYSE session is open
- Runs end-of-day collection after the configured settlement delay
- Collects earnings estimates, basic company information, and quarterly financial statements
- Downloads five years of quarterly market and company history
- Uses PostgreSQL upserts and collection status records to avoid repeatedly processing successful work
- Detects Yahoo Finance rate limiting and activates a two-hour coordinator cooldown
- Recovers interrupted jobs and records failed tickers for later review
- Supports immediate, one-off, scheduled, and status-only execution

## Technology Stack

| Area | Technology |
|---|---|
| Language | Python 3 |
| Market data | yfinance |
| Data processing | pandas, NumPy |
| Database | PostgreSQL with psycopg |
| Scheduling | APScheduler |
| Market calendar | pandas-market-calendars |
| Environment configuration | python-dotenv |

## Repository Structure

```text
Stock-Picker-Modular-1-python-data-scalp/
|-- README.md
|-- requirements.txt
|-- .gitignore
|-- stock_analysis/
|   |-- .env.example
|   |-- database.py
|   |-- automation/
|   |   |-- coordinator.py
|   |   |-- market_calendar.py
|   |   `-- scheduler.py
|   |-- collectors/
|   |   |-- ticker_universe.py
|   |   |-- market_data.py
|   |   |-- intraday_market.py
|   |   |-- daily_market.py
|   |   |-- company_data.py
|   |   |-- historical_market.py
|   |   `-- historical_company.py
|   |-- data/
|   `-- logs/
`-- .vscode/
    `-- settings.json
```

## How It Works

```text
Nasdaq/NYSE symbol directories
              |
              v
      ticker_universe.py
              |
              v
 current_market_data + collection_status
              |
              +--> intraday_market
              +--> daily_market
              +--> company_data (basic / earnings / financials)
              +--> historical_market
              `--> historical_company
                             |
                             v
                       PostgreSQL
```

The collection coordinator runs each collector as a separate Python process. This isolates collectors, allows per-job timeouts, captures process output in log files, and prevents one collector from blocking another.

The scheduler submits named jobs to the coordinator. The coordinator uses a priority queue and enforces a maximum queue size. Yahoo Finance rate limits activate a two-hour coordinator cooldown.

## Requirements

- Python 3.10 or newer is recommended
- PostgreSQL 12 or newer
- Network access to Yahoo Finance and Nasdaq Trader
- A writable `stock_analysis/data/` directory
- A writable `stock_analysis/logs/` directory
- A PostgreSQL user with table creation and insert/update permissions

## Installation

From the repository root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

For Linux or macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

## PostgreSQL and Environment Setup

Copy the example configuration:

```powershell
Copy-Item .\stock_analysis\.env.example .\stock_analysis\.env
```

Set the values in `stock_analysis/.env`:

```dotenv
DB_HOST=localhost
DB_PORT=5432
DB_NAME=stock_data
DB_USER=your_database_user
DB_PASSWORD=your_database_password
```

Do not commit `.env`. It is excluded by `.gitignore`.

If a real credential was previously committed, rotate it immediately. Removing the file from the repository does not remove it from Git history.

`stock_analysis/database.py` loads the environment file and exposes `get_connection()` for every collector.

## Database Tables

The collectors assume that the following PostgreSQL tables already exist. This repository does not currently include an SQL migration or schema initialization script.

| Table | Purpose |
|---|---|
| `current_market_data` | Latest market snapshot for each ticker |
| `current_company_data` | Latest basic, earnings, and financial company fields |
| `historical_market_data` | Quarterly market history |
| `historical_company_data` | Quarterly company history |
| `collection_status` | Pending, running, success, failure, retry, and rate-limit state |

`current_market_data.ticker` should be unique or have a primary key because collectors use ticker-based upserts.

`collection_status(ticker, collection_mode)` should be unique because collectors initialize and update status with that compound key.

## Initial Ticker Universe

Download and write a filtered ticker list:

```powershell
python -m stock_analysis.collectors.ticker_universe
```

Output:

```text
stock_analysis/data/us_tickers.txt
```

Ticker discovery uses:

- Nasdaq-listed directory
- Other-listed directory, filtered to NYSE and NYSE American exchanges

Normalization converts class-share notation such as `BRK.B` to Yahoo-compatible `BRK-B`.

## Database Connection Test

```powershell
python -m stock_analysis.database
```

A successful run prints the PostgreSQL server version.

## Running Collectors

### Intraday market data

```powershell
python -m stock_analysis.collectors.intraday_market --limit 50
python -m stock_analysis.collectors.intraday_market --limit 0
python -m stock_analysis.collectors.intraday_market --limit 50 --refresh
```

By default, live collection skips execution outside regular market hours. Use `--test` to allow testing with older observations.

```powershell
python -m stock_analysis.collectors.intraday_market --limit 50 --test
```

### Daily market data

```powershell
python -m stock_analysis.collectors.daily_market --limit 50
python -m stock_analysis.collectors.daily_market --limit 0 --refresh
```

### Company data

```powershell
python -m stock_analysis.collectors.company_data --mode basic --limit 25
python -m stock_analysis.collectors.company_data --mode earnings --limit 25
python -m stock_analysis.collectors.company_data --mode financials --limit 25
python -m stock_analysis.collectors.company_data --mode basic --limit 0 --refresh
```

| Mode | Data collected |
|---|---|
| `basic` | Long name, sector, industry, employees, description, website, executive data, and other basic fields |
| `earnings` | Earnings estimates and related EPS/revenue statistics |
| `financials` | Quarterly income statement, balance sheet, and cash flow values |

### Historical market data

```powershell
python -m stock_analysis.collectors.historical_market --limit 25
python -m stock_analysis.collectors.historical_market --limit 0
```

### Historical company data

```powershell
python -m stock_analysis.collectors.historical_company --limit 10
python -m stock_analysis.collectors.historical_company --limit 0
```

### Standalone market-data demonstration

```powershell
python -m stock_analysis.collectors.market_data
```

This demonstration collects AAPL and writes one snapshot to `current_market_data`.

## Running the Coordinator

Queue one or more collectors manually:

```powershell
python -m stock_analysis.automation.coordinator --jobs basic daily_market
python -m stock_analysis.automation.coordinator --jobs intraday_market earnings financials historical_market historical_company
```

Valid job names:

- `intraday_market`
- `daily_market`
- `earnings`
- `basic`
- `financials`
- `historical_market`
- `historical_company`

The queue is limited to 20 jobs and each collector name can only be queued once.

## Running the Scheduler

Start the persistent scheduler:

```powershell
python -m stock_analysis.automation.scheduler
```

Print the registered schedule and exit:

```powershell
python -m stock_analysis.automation.scheduler --status
```

Submit a collector immediately while starting the scheduler:

```powershell
python -m stock_analysis.automation.scheduler --run-now daily_market
```

Stop the process with `Ctrl+C` or `SIGTERM`. Scheduled jobs, the APScheduler thread, and the collection coordinator shut down together.

## Default Schedule

Times use `America/New_York`.

| Job | Schedule |
|---|---|
| Intraday market | Weekdays every 30 minutes from 10:00 AM through 3:30 PM |
| Daily market | Weekdays at 5:30 PM, plus an early-close check at 3:00 PM |
| Earnings estimates | Daily at 6:30 PM |
| Basic company information | Saturdays at 8:00 AM |
| Quarterly financials | Daily at 8:00 PM |
| Historical market | Daily at 9:00 PM |
| Historical company | Daily at 10:00 PM |

The scheduler uses the NYSE calendar to reject weekends and exchange holidays. Daily collection requires the market close plus a 90-minute settlement delay.

## Collection Status and Retry Behavior

Collector status records commonly contain:

- `pending`
- `running`
- `success`
- `failed`
- `rate_limited`

Retry behavior:

- Failed ticker: usually 60 minutes
- Rate-limited ticker: 120 minutes
- Interrupted `running` job: recovered and marked failed

## Logging and Output

Log files are written to `stock_analysis/logs/`:

| File | Component |
|---|---|
| `coordinator.log` | Job queue, process status, timeouts, and shutdown |
| `scheduler.log` | Scheduled jobs and scheduler lifecycle |
| `daily_market.log` | End-of-day collection |
| `intraday_market.log` | Intraday collection |
| `company_data.log` | Company, earnings, and financial collection |
| `historical_market.log` | Historical market collection |
| `historical_company.log` | Historical company collection |

Coordinator process output is also redirected to files such as `daily_market_process.log`.

Failed ticker files are written to `stock_analysis/data/`:

- `failed_intraday_tickers.txt`
- `failed_daily_tickers.txt`
- `failed_company_tickers.txt`
- `failed_historical_market.txt`
- `failed_historical_company.txt`

## Yahoo Finance and API Limitations

Yahoo Finance is an unofficial data source. Collectors may encounter:

- Temporary HTTP failures
- Missing or inconsistent fields
- Ticker delistings
- Yahoo Finance rate limiting
- Stale data or changed response formats

The project detects common rate-limit signals such as `YFRateLimitError`, HTTP 429, and “too many requests.” A rate limit activates the 120-minute cooldown and failed/rate-limited status tracking.

## Troubleshooting

### PostgreSQL connection fails

Confirm:

1. PostgreSQL is running and reachable.
2. `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, and `DB_PASSWORD` are correct.
3. PostgreSQL accepts connections from the machine running the project.
4. The database user has permission to access and update the required tables.

### Database table does not exist

Create the schema and required unique constraints before running collectors. There is currently no migration runner or automatic schema setup.

### Yahoo Finance returns no data

Check whether the ticker is still actively traded and whether its Yahoo symbol needs a suffix or normalization. Check the relevant collector log and failed-ticker file.

### Collection is stopped due to rate limiting

Wait for the 120-minute cooldown. The next retry time is tracked in collection status and the coordinator pauses the queue during cooldown.

### Intraday collection skips execution

This is expected outside regular NYSE hours. To test the download path against existing data:

```powershell
python -m stock_analysis.collectors.intraday_market --limit 50 --test
```

### Scheduler starts but a job does not run

Verify:

- The NYSE calendar reports the day as a trading day
- The collector is not already queued or running
- The queue is not full
- The database and Yahoo Finance are reachable

Use `--status` and inspect `coordinator.log` and `scheduler.log`.

## Code Review Summary

Strengths:

- Clear separation of ticker discovery, market collection, company collection, scheduling, and coordination
- Consistent logging and PostgreSQL status tracking
- Batch processing and bounded retry behavior
- Atomic ticker-universe file replacement
- NYSE-aware scheduling for holidays and early closes
- Numeric cleaning to prevent invalid PostgreSQL values

Gaps and risks:

- No SQL migration or schema initialization script
- No automated test suite
- Any previously committed database credential must be rotated
- Yahoo Finance response fields and formats may change
- Requirements do not pin exact package versions
- Direct process execution requires module commands to run from the repository root
- The Dockerfile is empty and does not provide usable container setup

## Development Notes

- Run module commands from the repository root so imports such as `stock_analysis.database` resolve correctly.
- The root `.venv/` directory should remain local and must not be committed.
- Use `--limit 0` to collect all eligible tickers.
- Use `--refresh` where supported to include previously successful records.
- Long-running collection should use the scheduler/coordinator rather than manually starting many collectors.

## License

No license file is currently included. Add an appropriate license before redistribution or publication.
