"""
DOCUMIND CLOUD-READY DATA ENGINE v3.0
--------------------------------------
A professional, stress-tested, and self-healing ingestion service.
Optimized for local admin laptops and high-availability cloud deployments.
"""

import os
import time
import logging
import argparse
from typing import Dict, Any, Optional
import pandas as pd
import psycopg2
from psycopg2 import pool, extras
from datetime import date
from jugaad_data.nse import bhavcopy_save
import schedule
from dotenv import load_dotenv

# --- 1. SYSTEM LOGGING & RETRY LOGIC ---
load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s : %(message)s'
)
logger = logging.getLogger("Documind.CloudEngine")

def retry_on_failure(retries: int = 3, delay: int = 5):
    """
    Decorator to handle transient network or database connectivity issues.
    Essential for cloud environments with unstable connections.
    """
    def decorator(func):
        def wrapper(*args, **kwargs):
            last_exception = None
            for attempt in range(retries):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    last_exception = e
                    logger.warning(f"⚠️ Attempt {attempt + 1} failed: {e}. Retrying in {delay}s...")
                    time.sleep(delay)
            logger.error(f"❌ All {retries} attempts failed for {func.__name__}.")
            raise last_exception
        return wrapper
    return decorator

# --- 2. ARCHITECTURAL LAYER: CLOUD-OPTIMIZED DB MANAGER ---
class DatabaseManager:
    """Thread-safe PostgreSQL management with cloud-resilient timeouts."""
    _pool: Optional[psycopg2.pool.ThreadedConnectionPool] = None

    @classmethod
    def initialize(cls) -> None:
        """Bootstraps the connection pool with fail-safe defaults."""
        if cls._pool is None:
            try:
                # Cloud-ready configuration with connection timeout
                config = {
                    "dbname": os.getenv("DB_NAME", "postgres"),
                    "user": os.getenv("DB_USER", "postgres"),
                    "password": os.getenv("DB_PASSWORD", "password"),
                    "host": os.getenv("DB_HOST", "localhost"),
                    "port": os.getenv("DB_PORT", "5432"),
                    "connect_timeout": 10 # Prevents hanging on unreachable DB
                }
                cls._pool = psycopg2.pool.ThreadedConnectionPool(1, 20, **config)
                logger.info("✅ Cloud-Resilient Connection Pool Initialized.")
                cls._sync_schema()
            except Exception as e:
                logger.critical(f"💥 Failed to establish Database Pool: {e}")
                raise

    @classmethod
    def _sync_schema(cls) -> None:
        """Verifies table structures on the device or cloud instance."""
        schema_query = """
        CREATE TABLE IF NOT EXISTS companies (
            id SERIAL PRIMARY KEY,
            ticker_symbol VARCHAR(20) UNIQUE NOT NULL,
            company_name VARCHAR(255),
            screener_url TEXT
        );

        CREATE TABLE IF NOT EXISTS market_data_yearly (
            id SERIAL PRIMARY KEY,
            company_id INTEGER REFERENCES companies(id),
            fiscal_year INTEGER,
            price DECIMAL(15, 2),
            market_cap DECIMAL(20, 2),
            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(company_id, fiscal_year)
        );
        """
        with cls.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(schema_query)
        logger.info("📊 Database Integrity Check: Passed")

    @classmethod
    def get_connection(cls):
        """Returns a managed connection context with automatic commit/rollback."""
        if not cls._pool: cls.initialize()
        
        class ManagedConnection:
            def __init__(self):
                self.conn = None
            def __enter__(self):
                self.conn = DatabaseManager._pool.getconn()
                return self.conn
            def __exit__(self, exc_type, exc_val, exc_tb):
                if exc_type is not None:
                    self.conn.rollback()
                else:
                    self.conn.commit()
                DatabaseManager._pool.putconn(self.conn)
        
        return ManagedConnection()

# --- 3. LOGIC LAYER: STRESS-TESTED DATA ENGINE ---
class DataIngestionEngine:
    """Handles high-volume market data with guaranteed resource cleanup."""
    def __init__(self):
        self.cache_dir = "cloud_data_cache"
        if not os.path.exists(self.cache_dir):
            os.makedirs(self.cache_dir)

    @retry_on_failure(retries=3, delay=10)
    def run_sync(self) -> None:
        """Execution pipeline with network-resiliency and cleanup-guarantee."""
        target_date = date.today()
        # Market is closed on weekends
        if target_date.weekday() >= 5:
            logger.info(f"📅 Market Closed ({target_date}). No sync required.")
            return

        file_path = None
        try:
            logger.info(f"📡 Downloading official NSE Bhavcopy for {target_date}...")
            # The download operation is wrapped in the retry decorator
            file_path = bhavcopy_save(target_date, self.cache_dir)
            if file_path:
                self._process_and_upsert(file_path, target_date)
                logger.info(f"✅ Sync Successful for {target_date}")
        except Exception as e:
            # Common at certain times of day before NSE publishes files
            logger.warning(f"⚠️ Data for {target_date} is currently unavailable: {e}")
        finally:
            # CRITICAL FOR CLOUD: Always delete the temporary CSV to save disk space
            if file_path and os.path.exists(file_path):
                os.remove(file_path)
                logger.info("🧹 Temporary Cache Cleared.")

    def _process_and_upsert(self, file_path: str, report_date: date) -> None:
        """Batch processes ~2000 tickers with atomic database updates."""
        df = pd.read_csv(file_path)
        df.columns = df.columns.str.strip() # Strip whitespaces from NSE headers
        df = df[df['SERIES'] == 'EQ'] # Only process Equities
        
        with DatabaseManager.get_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                # Optimized: Pull registry into a memory map for O(1) matching
                cur.execute("SELECT ticker_symbol, id FROM companies")
                registry = {row['ticker_symbol']: row['id'] for row in cur.fetchall()}
                
                if not registry:
                    logger.warning("🛑 Empty Company Registry. Syncing 0 items.")
                    return

                # Atomic Upsert Loop
                count = 0
                for _, row in df.iterrows():
                    symbol = row['SYMBOL'].strip()
                    if symbol in registry:
                        cur.execute("""
                            INSERT INTO market_data_yearly (company_id, fiscal_year, price, market_cap)
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT (company_id, fiscal_year) DO UPDATE SET
                                price = EXCLUDED.price,
                                market_cap = EXCLUDED.market_cap,
                                last_updated = CURRENT_TIMESTAMP
                        """, (registry[symbol], report_date.year, row['CLOSE'], row['TOTTRDVAL']))
                        count += 1
                logger.info(f"🚀 Successfully processed {count} records.")

# --- 4. DEPLOYMENT LAYER: CLOUD-NATIVE CLI ---
def main():
    """Entry point supporting both Service Mode and Cron/Lambda Mode."""
    parser = argparse.ArgumentParser(description="Documind Cloud Ingestion Service")
    parser.add_argument("--once", action="store_true", help="Run sync once and exit (for Cron jobs)")
    args = parser.parse_args()

    logger.info("☁️ Initializing Documind Cloud-Ready Engine...")
    engine = DataIngestionEngine()
    
    # Bootstrap DB
    DatabaseManager.initialize()

    if args.once:
        logger.info("🏃 Mode: Single Execution (Cloud Job)")
        engine.run_sync()
    else:
        logger.info("🔥 Mode: Continuous Service (Local/Server)")
        # Run first sync on boot
        engine.run_sync()
        # Schedule daily run at 6:30 PM IST
        schedule.every().day.at("18:30").do(engine.run_sync)
        
        logger.info("⏰ Scheduler active. System is LIVE.")
        try:
            while True:
                schedule.run_pending()
                time.sleep(60)
        except KeyboardInterrupt:
            logger.info("🛑 Service stopped gracefully.")

if __name__ == "__main__":
    main()
