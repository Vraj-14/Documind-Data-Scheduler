"""
Financials Updater
==================
Fetches income statement, balance sheet, and cash flow data
from yfinance and upserts into financials_yearly table.

Runs every 90 days (quarterly cadence matches yfinance update cycle).
"""

import yfinance as yf
import pandas as pd
import logging
from db import get_connection, get_all_companies

log = logging.getLogger(__name__)

# Years to fetch — always keep a rolling 3-year window
TARGET_YEARS = [2023, 2024, 2025]


def clean(val):
    """Convert yfinance value to float, or None if missing/NaN."""
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except Exception:
        pass
    return float(val)


def update_financials():

    companies = get_all_companies()
    conn = get_connection()
    cur = conn.cursor()

    success_count = 0
    fail_count = 0

    for company_id, ticker in companies:
        try:
            stock = yf.Ticker(ticker)

            income_stmt  = stock.financials
            balance_sheet = stock.balance_sheet
            cash_flow    = stock.cashflow

            if income_stmt.empty:
                log.warning(f"   ⚠️  No income data for {ticker} — skipping.")
                continue

            for date in income_stmt.columns:
                year = date.year

                if year not in TARGET_YEARS:
                    continue

                # ── Income Statement ───────────────────────────
                revenue    = income_stmt.loc['Total Revenue', date]  if 'Total Revenue' in income_stmt.index  else None
                net_profit = income_stmt.loc['Net Income', date]     if 'Net Income'    in income_stmt.index  else None
                eps        = income_stmt.loc['Basic EPS', date]      if 'Basic EPS'     in income_stmt.index  else None

                # ── Balance Sheet ──────────────────────────────
                total_assets = balance_sheet.loc['Total Assets', date]         if not balance_sheet.empty and 'Total Assets'        in balance_sheet.index else None
                total_debt   = balance_sheet.loc['Total Debt', date]           if not balance_sheet.empty and 'Total Debt'          in balance_sheet.index else None
                total_equity = balance_sheet.loc['Stockholders Equity', date]  if not balance_sheet.empty and 'Stockholders Equity'  in balance_sheet.index else None

                # ── Cash Flow ──────────────────────────────────
                op_cash_flow = cash_flow.loc['Operating Cash Flow', date] if not cash_flow.empty and 'Operating Cash Flow' in cash_flow.index else None

                # ── Upsert ─────────────────────────────────────
                cur.execute("""
                    INSERT INTO financials_yearly
                        (company_id, fiscal_year, revenue, net_profit, eps,
                         total_assets, total_debt, total_equity, operating_cash_flow)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (company_id, fiscal_year)
                    DO UPDATE SET
                        revenue              = EXCLUDED.revenue,
                        net_profit           = EXCLUDED.net_profit,
                        eps                  = EXCLUDED.eps,
                        total_assets         = EXCLUDED.total_assets,
                        total_debt           = EXCLUDED.total_debt,
                        total_equity         = EXCLUDED.total_equity,
                        operating_cash_flow  = EXCLUDED.operating_cash_flow;
                """, (
                    company_id, year,
                    clean(revenue), clean(net_profit), clean(eps),
                    clean(total_assets), clean(total_debt), clean(total_equity),
                    clean(op_cash_flow)
                ))

            conn.commit()
            log.info(f"   ✅ {ticker} financials updated.")
            success_count += 1

        except Exception as e:
            conn.rollback()
            log.error(f"   ❌ {ticker} failed: {e}")
            fail_count += 1

    cur.close()
    conn.close()
    log.info(f"   Financials done — {success_count} succeeded, {fail_count} failed.")