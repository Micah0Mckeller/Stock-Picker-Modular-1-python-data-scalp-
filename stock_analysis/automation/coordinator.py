import argparse
import heapq
import itertools
import logging
import os
import re
import signal
import subprocess
import sys
import threading
import time

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

RATE_LIMIT_COOLDOWN_MINUTES = 120

# Maximum number of queued jobs.
MAX_QUEUE_SIZE = 20

# Seconds to wait for a process to exit gracefully.
SHUTDOWN_TIMEOUT = 30


# ============================================================
# LOGGING
# ============================================================

logger = logging.getLogger("coordinator")
logger.setLevel(logging.INFO)

if not logger.handlers:

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = logging.FileHandler(
        LOG_DIR / "coordinator.log",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    logger.addHandler(console)
    logger.addHandler(file_handler)


# ============================================================
# COLLECTOR CONFIGURATION
# ============================================================

@dataclass(frozen=True)
class CollectorConfig:

    name: str
    module: str
    priority: int

    arguments: tuple = ()

    # Maximum execution time in seconds.
    timeout: int = 3600


COLLECTORS = {

    "intraday_market": CollectorConfig(
        name="intraday_market",
        module="stock_analysis.collectors.intraday_market",
        priority=1,
        arguments=("--limit", "0"),
        timeout=1800
    ),

    "daily_market": CollectorConfig(
        name="daily_market",
        module="stock_analysis.collectors.daily_market",
        priority=2,
        arguments=("--limit", "0"),
        timeout=3600
    ),

    "earnings": CollectorConfig(
        name="earnings",
        module="stock_analysis.collectors.company_data",
        priority=3,
        arguments=(
            "--mode", "earnings",
            "--limit", "25"
        ),
        timeout=1800
    ),

    "basic": CollectorConfig(
        name="basic",
        module="stock_analysis.collectors.company_data",
        priority=4,
        arguments=(
            "--mode", "basic",
            "--limit", "25"
        ),
        timeout=1800
    ),

    "financials": CollectorConfig(
        name="financials",
        module="stock_analysis.collectors.company_data",
        priority=5,
        arguments=(
            "--mode", "financials",
            "--limit", "25"
        ),
        timeout=1800
    ),

    "historical_market": CollectorConfig(
        name="historical_market",
        module="stock_analysis.collectors.historical_market",
        priority=6,
        arguments=("--limit", "25"),
        timeout=1800
    ),

    "historical_company": CollectorConfig(
        name="historical_company",
        module="stock_analysis.collectors.historical_company",
        priority=7,
        arguments=("--limit", "10"),
        timeout=1800
    )
}


# ============================================================
# JOB DEFINITION
# ============================================================

@dataclass(order=True)
class CollectionJob:

    priority: int

    sequence: int

    name: str = field(compare=False)

    submitted_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc),
        compare=False
    )


# ============================================================
# RATE LIMIT DETECTION
# ============================================================

RATE_LIMIT_PATTERNS = [
    r"YFRateLimitError",
    r"Too Many Requests",
    r"HTTP\s*429",
    r"response code=429",
    r"Rate limited:\s*True",
    r"Rate limiting detected",
    r"Collection stopped because Yahoo Finance rate limiting",
    r"Stopping collection due to rate limiting"
]


def contains_rate_limit(text):

    return any(
        re.search(pattern, text, re.IGNORECASE)
        for pattern in RATE_LIMIT_PATTERNS
    )


# ============================================================
# COLLECTION COORDINATOR
# ============================================================

class CollectionCoordinator:

    def __init__(self):

        self.queue = []

        self.sequence = itertools.count()

        self.lock = threading.RLock()

        self.condition = threading.Condition(self.lock)

        self.stop_event = threading.Event()

        self.active_job = None

        self.active_process = None

        self.cooldown_until = None

        self.queued_names = set()

        self.worker_thread = None

        logger.info(
            "Collection coordinator initialized"
        )

    # ========================================================
    # ADD JOB
    # ========================================================

    def submit(self, name):

        if name not in COLLECTORS:

            raise ValueError(
                f"Unknown collector: {name}"
            )

        config = COLLECTORS[name]

        with self.condition:

            if self.stop_event.is_set():

                logger.warning(
                    "Coordinator is shutting down"
                )

                return False

            if name in self.queued_names:

                logger.info(
                    "%s is already queued",
                    name
                )

                return False

            if self.active_job == name:

                logger.info(
                    "%s is already running",
                    name
                )

                return False

            if len(self.queue) >= MAX_QUEUE_SIZE:

                logger.warning(
                    "Collection queue is full"
                )

                return False

            job = CollectionJob(
                priority=config.priority,
                sequence=next(self.sequence),
                name=name
            )

            heapq.heappush(
                self.queue,
                job
            )

            self.queued_names.add(name)

            logger.info(
                "Queued %s | priority=%s",
                name,
                config.priority
            )

            self.condition.notify_all()

        return True

    # ========================================================
    # RATE LIMIT COOLDOWN
    # ========================================================

    def activate_cooldown(self):

        cooldown = timedelta(
            minutes=RATE_LIMIT_COOLDOWN_MINUTES
        )

        with self.condition:

            self.cooldown_until = (
                datetime.now(timezone.utc)
                + cooldown
            )

            logger.warning(
                "Yahoo Finance cooldown activated until %s",
                self.cooldown_until.isoformat()
            )

            self.condition.notify_all()

    def cooldown_remaining(self):

        with self.lock:

            if self.cooldown_until is None:
                return 0

            remaining = (
                self.cooldown_until
                - datetime.now(timezone.utc)
            ).total_seconds()

            return max(0, remaining)

    # ========================================================
    # EXECUTE COLLECTOR
    # ========================================================

    def execute_job(self, job):

        config = COLLECTORS[job.name]

        command = [
            sys.executable,
            "-u",
            "-m",
            config.module,
            *config.arguments
        ]

        logger.info(
            "Starting collector: %s",
            job.name
        )

        logger.info(
            "Command: %s",
            " ".join(command)
        )

        start_time = time.monotonic()

        output_file = (
            LOG_DIR / f"{job.name}_process.log"
        )

        # Run from the directory containing stock_analysis.
        project_root = BASE_DIR.parent

        process = None
        timed_out = False
        interrupted = False

        try:

            with open(
                output_file,
                "a",
                encoding="utf-8"
            ) as log:

                log.write(
                    f"\n===== {datetime.now(timezone.utc).isoformat()} =====\n"
                )

                log.flush()

                process = subprocess.Popen(
                    command,
                    cwd=project_root,
                    stdout=log,
                    stderr=subprocess.STDOUT
                )

                with self.lock:
                    self.active_process = process

                while process.poll() is None:

                    if self.stop_event.is_set():

                        interrupted = True

                        self.terminate_process(process)

                        break

                    elapsed = (
                        time.monotonic() - start_time
                    )

                    if elapsed >= config.timeout:

                        timed_out = True

                        logger.error(
                            "%s exceeded timeout",
                            job.name
                        )

                        self.terminate_process(process)

                        break

                    time.sleep(1)

                return_code = process.wait()

        except Exception as error:

            logger.exception(
                "Unable to execute %s: %s",
                job.name,
                error
            )

            return False

        finally:

            with self.lock:
                self.active_process = None

        elapsed = time.monotonic() - start_time

        logger.info(
            "%s finished | exit=%s | duration=%.2fs",
            job.name,
            return_code,
            elapsed
        )

        # Read the output generated by this execution.
        # For simplicity, inspect the last portion of the log.
        try:

            with open(
                output_file,
                "rb"
            ) as log:

                log.seek(0, os.SEEK_END)

                size = log.tell()

                log.seek(
                    max(0, size - 65536)
                )

                output = log.read().decode(
                    "utf-8",
                    errors="replace"
                )

        except OSError:

            output = ""

        if contains_rate_limit(output):

            logger.warning(
                "%s encountered Yahoo Finance rate limiting",
                job.name
            )

            self.activate_cooldown()

            return False

        if timed_out:

            logger.error(
                "%s timed out",
                job.name
            )

            return False

        if interrupted:

            logger.warning(
                "%s interrupted during shutdown",
                job.name
            )

            return False

        if return_code != 0:

            logger.error(
                "%s failed with exit code %s",
                job.name,
                return_code
            )

            return False

        logger.info(
            "%s completed successfully",
            job.name
        )

        return True

    # ========================================================
    # TERMINATE PROCESS
    # ========================================================

    def terminate_process(self, process):

        if process.poll() is not None:
            return

        process.terminate()

        try:

            process.wait(
                timeout=SHUTDOWN_TIMEOUT
            )

        except subprocess.TimeoutExpired:

            logger.warning(
                "Force-killing collector process"
            )

            process.kill()
            process.wait()

    # ========================================================
    # WORKER LOOP
    # ========================================================

    def worker_loop(self):

        logger.info(
            "Coordinator worker started"
        )

        while not self.stop_event.is_set():

            with self.condition:

                while not self.stop_event.is_set():

                    remaining = self.cooldown_remaining()

                    if remaining > 0:

                        logger.info(
                            "Cooldown active: %.0f seconds remaining",
                            remaining
                        )

                        self.condition.wait(
                            timeout=min(remaining, 60)
                        )

                        continue

                    if self.queue:
                        break

                    self.condition.wait(timeout=5)

                if self.stop_event.is_set():
                    break

                job = heapq.heappop(
                    self.queue
                )

                self.queued_names.discard(
                    job.name
                )

                self.active_job = job.name

            try:

                self.execute_job(job)

            except Exception:

                logger.exception(
                    "Unexpected coordinator error"
                )

            finally:

                with self.condition:

                    self.active_job = None

                    self.condition.notify_all()

        logger.info(
            "Coordinator worker stopped"
        )

    # ========================================================
    # START
    # ========================================================

    def start(self):

        with self.lock:

            if (
                self.worker_thread is not None
                and self.worker_thread.is_alive()
            ):
                return

            self.stop_event.clear()

            self.worker_thread = threading.Thread(
                target=self.worker_loop,
                name="collection-worker",
                daemon=False
            )

            self.worker_thread.start()

        logger.info(
            "Coordinator started"
        )

    # ========================================================
    # STOP
    # ========================================================

    def stop(self):

        logger.info(
            "Stopping collection coordinator"
        )

        self.stop_event.set()

        with self.condition:
            self.condition.notify_all()

        with self.lock:
            process = self.active_process

        if process is not None:
            self.terminate_process(process)

        if self.worker_thread is not None:

            if (
                threading.current_thread()
                is not self.worker_thread
            ):
                self.worker_thread.join(
                    timeout=SHUTDOWN_TIMEOUT + 10
                )

        logger.info(
            "Coordinator shutdown complete"
        )

    # ========================================================
    # STATUS
    # ========================================================

    def get_status(self):

        with self.lock:

            return {
                "active_job": self.active_job,
                "queued_jobs": [
                    job.name
                    for job in sorted(self.queue)
                ],
                "cooldown_remaining_seconds":
                    self.cooldown_remaining(),
                "running": (
                    self.worker_thread is not None
                    and self.worker_thread.is_alive()
                )
            }


# ============================================================
# COMMAND-LINE TESTING
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Stock collection coordinator"
    )

    parser.add_argument(
        "--jobs",
        nargs="+",
        choices=list(COLLECTORS.keys()),
        default=["basic"],
        help="Collectors to queue"
    )

    args = parser.parse_args()

    coordinator = CollectionCoordinator()

    coordinator.start()

    for job_name in args.jobs:
        coordinator.submit(job_name)

    try:

        while True:

            status = coordinator.get_status()

            if (
                status["active_job"] is None
                and not status["queued_jobs"]
            ):
                break

            time.sleep(1)

    except KeyboardInterrupt:

        logger.info(
            "Keyboard interrupt received"
        )

    finally:

        coordinator.stop()


if __name__ == "__main__":
    main()