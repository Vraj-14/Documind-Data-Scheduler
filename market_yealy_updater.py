"""
Market Data Updater
===================
Fetches live market metrics (price, market cap, PE, PB, dividend yield)
from yfinance and upserts into market_data_yearly table.

Runs every 24 hours since market prices change daily.
"""

import yfinance as yf
import logging
from datetime import datetime
from db import get_connection, get_all_companies

log = logging.getLogger(__name__)


def update_market_data():

    companies = get_all_companies()
    conn = get_connection()
    cur = conn.cursor()

    current_year = datetime.now().year
    success_count = 0
    fail_count = 0

    for company_id, ticker in companies:
        try:
            stock = yf.Ticker(ticker)
            info  = stock.info

            market_cap  = info.get("marketCap")
            share_price = info.get("currentPrice")
            pe_ratio    = info.get("trailingPE")
            pb_ratio    = info.get("priceToBook")

            # yfinance returns dividend yield as a decimal (0.02 = 2%)
            div_yield = info.get("dividendYield", 0)
            if div_yield is not None:
                div_yield = div_yield * 100          # store as percentage

            cur.execute("""
                INSERT INTO market_data_yearly
                    (company_id, fiscal_year, market_cap, share_price,
                     pe_ratio, pb_ratio, dividend_yield)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (company_id, fiscal_year)
                DO UPDATE SET
                    market_cap     = EXCLUDED.market_cap,
                    share_price    = EXCLUDED.share_price,
                    pe_ratio       = EXCLUDED.pe_ratio,
                    pb_ratio       = EXCLUDED.pb_ratio,
                    dividend_yield = EXCLUDED.dividend_yield,
                    created_at     = CURRENT_TIMESTAMP;
            """, (
                company_id, current_year,
                market_cap, share_price, pe_ratio, pb_ratio, div_yield
            ))

            log.info(f"   ✅ {ticker} — ₹{share_price}")
            success_count += 1

        except Exception as e:
            log.error(f"   ❌ {ticker} failed: {e}")
            fail_count += 1

    conn.commit()
    cur.close()
    conn.close()
    log.info(f"   Market data done — {success_count} succeeded, {fail_count} failed.")