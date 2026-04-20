"""
Documind Data Updater - Microservice
=====================================
Runs independently from the main Documind FastAPI project.
Shares the same PostgreSQL database.

Schedule:
  - financials_yearly   → every 90 days
  - market_data_yearly  → every 24 hours
"""

import schedule
import time
import logging
from datetime import datetime

from financials_yearly_updater import update_financials
from market_yealy_updater import update_market_data

# ── Logging Setup ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    handlers=[
        logging.FileHandler("scheduler.log"),
        logging.StreamHandler()           # also prints to terminal
    ]
)
log = logging.getLogger(__name__)


# ── Wrappers (so schedule can call them cleanly) ───────────────

def run_market_update():
    log.info("⏰ [24h trigger] Starting market data update...")
    try:
        update_market_data()
        log.info("✅ Market data update complete.")
    except Exception as e:
        log.error(f"❌ Market data update failed: {e}")


def run_financials_update():
    log.info("⏰ [90d trigger] Starting financials update...")
    try:
        update_financials()
        log.info("✅ Financials update complete.")
    except Exception as e:
        log.error(f"❌ Financials update failed: {e}")


# ── Schedule Definition ────────────────────────────────────────

# Market data  → every 24 hours
schedule.every(1).minute.do(run_market_update)

# Financials   → every 90 days
schedule.every(90).days.do(run_financials_update)


# ── Startup: run both once immediately on launch ───────────────

if __name__ == "__main__":
    log.info("🚀 Documind Scheduler Microservice starting...")
    log.info(f"   Market data   : every 24 hours")
    log.info(f"   Financials    : every 90 days")
    log.info("")

    # Run once immediately so DB is fresh on first boot
    log.info("▶ Running initial data fetch on startup...")
    run_market_update()
    run_financials_update()

    log.info("📅 Scheduler is now running. Press Ctrl+C to stop.\n")

    # Keep alive — checks every 60 seconds if any job is due
    while True:
        schedule.run_pending()
        time.sleep(60)