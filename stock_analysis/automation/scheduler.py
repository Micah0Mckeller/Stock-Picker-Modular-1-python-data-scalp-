import argparse
import logging
import signal
import threading
import time

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from stock_analysis.automation.coordinator import (
    CollectionCoordinator,
    COLLECTORS
)

from stock_analysis.automation.market_calendar import (
    is_market_open,
    is_trading_day,
    get_session_schedule,
    should_run_daily_market
)


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

EASTERN = ZoneInfo("America/New_York")

SCHEDULER_CHECK_SECONDS = 5

# Daily collector should run after market data settles.
DAILY_MARKET_DELAY_MINUTES = 90


# ============================================================
# LOGGING
# ============================================================

logger = logging.getLogger("stock_scheduler")

logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "scheduler.log",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    logger.addHandler(console)
    logger.addHandler(file_handler)


# ============================================================
# STOCK COLLECTION SCHEDULER
# ============================================================

class StockCollectionScheduler:

    def __init__(self):

        self.coordinator = CollectionCoordinator()

        self.scheduler = BackgroundScheduler(
            timezone=EASTERN,
            job_defaults={
                "coalesce": True,
                "max_instances": 1,
                "misfire_grace_time": 300
            }
        )

        self.shutdown_event = threading.Event()

        self.started = False

        logger.info(
            "Stock collection scheduler initialized"
        )

    # ========================================================
    # SUBMIT JOB
    # ========================================================

    def submit_job(self, name):

        if self.shutdown_event.is_set():
            return False

        if name not in COLLECTORS:

            logger.error(
                "Unknown collector: %s",
                name
            )

            return False

        accepted = self.coordinator.submit(name)

        if accepted:

            logger.info(
                "Submitted collector: %s",
                name
            )

        else:

            logger.info(
                "Collector not queued: %s",
                name
            )

        return accepted

    # ========================================================
    # INTRADAY MARKET
    # ========================================================

    def run_intraday_market(self):

        if not is_market_open():

            logger.info(
                "Intraday collection skipped: market closed"
            )

            return

        self.submit_job("intraday_market")

    # ========================================================
    # DAILY MARKET
    # ========================================================

    def run_daily_market(self):

        if not should_run_daily_market(
            delay_minutes=DAILY_MARKET_DELAY_MINUTES
        ):

            logger.info(
                "Daily collection skipped: "
                "market data window not reached"
            )

            return

        self.submit_job("daily_market")

    # ========================================================
    # EARNINGS DATA
    # ========================================================

    def run_earnings(self):

        logger.info(
            "Checking earnings collection eligibility"
        )

        self.submit_job("earnings")

    # ========================================================
    # BASIC COMPANY INFORMATION
    # ========================================================

    def run_basic(self):

        self.submit_job("basic")

    # ========================================================
    # QUARTERLY FINANCIALS
    # ========================================================

    def run_financials(self):

        self.submit_job("financials")

    # ========================================================
    # HISTORICAL MARKET
    # ========================================================

    def run_historical_market(self):

        self.submit_job("historical_market")

    # ========================================================
    # HISTORICAL COMPANY
    # ========================================================

    def run_historical_company(self):

        self.submit_job("historical_company")

    # ========================================================
    # REGISTER SCHEDULES
    # ========================================================

    def register_jobs(self):

        # ----------------------------------------------------
        # INTRADAY MARKET
        # ----------------------------------------------------

        # Check every 30 minutes during regular market hours.
        # The calendar determines whether trading is active.

        self.scheduler.add_job(
            self.run_intraday_market,

            trigger=CronTrigger(
                day_of_week="mon-fri",
                hour="10-15",
                minute="0,30",
                timezone=EASTERN
            ),

            id="intraday_market",
            name="Intraday Market Collection",
            replace_existing=True
        )

        # ----------------------------------------------------
        # DAILY MARKET
        # ----------------------------------------------------

        # Normal session closes at 4 PM ET.
        # A 90-minute delay places collection at 5:30 PM.
        # Early-close days are handled separately below.

        self.scheduler.add_job(
            self.run_daily_market,

            trigger=CronTrigger(
                day_of_week="mon-fri",
                hour=17,
                minute=30,
                timezone=EASTERN
            ),

            id="daily_market",
            name="Daily Market Collection",
            replace_existing=True
        )

        # Additional check for early-close sessions.
        self.scheduler.add_job(
            self.run_daily_market,

            trigger=CronTrigger(
                day_of_week="mon-fri",
                hour=15,
                minute=0,
                timezone=EASTERN
            ),

            id="daily_market_early_close",
            name="Early Close Daily Market Check",
            replace_existing=True
        )

        # ----------------------------------------------------
        # EARNINGS ESTIMATES
        # ----------------------------------------------------

        self.scheduler.add_job(
            self.run_earnings,

            trigger=CronTrigger(
                hour=18,
                minute=30,
                timezone=EASTERN
            ),

            id="earnings",
            name="Earnings Estimates",
            replace_existing=True
        )

        # ----------------------------------------------------
        # BASIC COMPANY DATA
        # ----------------------------------------------------

        self.scheduler.add_job(
            self.run_basic,

            trigger=CronTrigger(
                day_of_week="sat",
                hour=8,
                minute=0,
                timezone=EASTERN
            ),

            id="basic",
            name="Basic Company Information",
            replace_existing=True
        )

        # ----------------------------------------------------
        # QUARTERLY FINANCIALS
        # ----------------------------------------------------

        self.scheduler.add_job(
            self.run_financials,

            trigger=CronTrigger(
                hour=20,
                minute=0,
                timezone=EASTERN
            ),

            id="financials",
            name="Quarterly Financial Statements",
            replace_existing=True
        )

        # ----------------------------------------------------
        # HISTORICAL MARKET
        # ----------------------------------------------------

        self.scheduler.add_job(
            self.run_historical_market,

            trigger=CronTrigger(
                hour=21,
                minute=0,
                timezone=EASTERN
            ),

            id="historical_market",
            name="Historical Market Collection",
            replace_existing=True
        )

        # ----------------------------------------------------
        # HISTORICAL COMPANY
        # ----------------------------------------------------

        self.scheduler.add_job(
            self.run_historical_company,

            trigger=CronTrigger(
                hour=22,
                minute=0,
                timezone=EASTERN
            ),

            id="historical_company",
            name="Historical Company Collection",
            replace_existing=True
        )

        logger.info(
            "Registered %s scheduled jobs",
            len(self.scheduler.get_jobs())
        )

    # ========================================================
    # START SCHEDULER
    # ========================================================

    def start(self):

        if self.started:
            return

        self.shutdown_event.clear()

        self.coordinator.start()

        self.register_jobs()

        self.scheduler.start()

        self.started = True

        logger.info(
            "Stock collection scheduler started"
        )

        self.print_schedule()

    # ========================================================
    # PRINT SCHEDULE
    # ========================================================

    def print_schedule(self):

        print("\n" + "=" * 70)
        print("STOCK COLLECTION AUTOMATION")
        print("=" * 70)

        for job in self.scheduler.get_jobs():

            print(
                f"{job.id:30} "
                f"Next: {job.next_run_time}"
            )

        print("=" * 70)

    # ========================================================
    # STATUS
    # ========================================================

    def get_status(self):

        coordinator_status = (
            self.coordinator.get_status()
        )

        return {
            "scheduler_running": self.scheduler.running,
            "active_collector":
                coordinator_status["active_job"],
            "queued_collectors":
                coordinator_status["queued_jobs"],
            "cooldown_remaining_seconds":
                coordinator_status[
                    "cooldown_remaining_seconds"
                ],
            "scheduled_jobs": len(
                self.scheduler.get_jobs()
            )
        }

    # ========================================================
    # SHUTDOWN
    # ========================================================

    def stop(self):

        if self.shutdown_event.is_set():
            return

        logger.info(
            "Stopping stock collection scheduler"
        )

        self.shutdown_event.set()

        if self.scheduler.running:

            self.scheduler.shutdown(
                wait=False
            )

        self.coordinator.stop()

        self.started = False

        logger.info(
            "Scheduler shutdown complete"
        )


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Automated stock data collection"
    )

    parser.add_argument(
        "--status",
        action="store_true",
        help="Print scheduled jobs and exit"
    )

    parser.add_argument(
        "--run-now",
        choices=list(COLLECTORS.keys()),
        help="Queue a collector immediately"
    )

    args = parser.parse_args()

    automation = StockCollectionScheduler()

    # --------------------------------------------------------
    # SIGNAL HANDLING
    # --------------------------------------------------------

    def handle_shutdown(signum, frame):

        logger.info(
            "Shutdown signal received: %s",
            signum
        )

        automation.shutdown_event.set()

    signal.signal(
        signal.SIGINT,
        handle_shutdown
    )

    signal.signal(
        signal.SIGTERM,
        handle_shutdown
    )

    try:

        automation.start()

        if args.run_now:

            automation.submit_job(
                args.run_now
            )

        if args.status:

            return

        while not automation.shutdown_event.is_set():

            time.sleep(
                SCHEDULER_CHECK_SECONDS
            )

    except KeyboardInterrupt:

        logger.info(
            "Keyboard interrupt received"
        )

    finally:

        automation.stop()


if __name__ == "__main__":
    main()