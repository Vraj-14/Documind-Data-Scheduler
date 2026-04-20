"""
Shared database connection for the scheduler microservice.
Points to the same Documind PostgreSQL instance as the main project.
"""

import psycopg2
import logging

log = logging.getLogger(__name__)

DB_CONFIG = {
    "dbname": "Documind",
    "user": "postgres",
    "password": "postgres",       # ← same as your main project's database.py
    "host": "localhost",
    "port": "5432"
}


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def get_all_companies():
    """
    Returns list of (company_id, ticker_symbol) tuples from company_master.
    Both updaters need this — fetched once here to avoid duplication.
    """
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("SELECT id, ticker_symbol FROM company_master")
    companies = cur.fetchall()
    cur.close()
    conn.close()
    log.info(f"   Loaded {len(companies)} companies from company_master.")
    return companies