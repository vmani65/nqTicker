import sqlite3
from datetime import datetime, timezone, timedelta

IST = timezone(timedelta(hours=5, minutes=30))
DB = "D:/Softwares/sqlite/nifty_ticks.db"

conn = sqlite3.connect(DB)
cur = conn.cursor()

# Row count and date range
cur.execute("SELECT COUNT(*), MIN(ts_ms), MAX(ts_ms) FROM nifty_ticks")
count, tmin, tmax = cur.fetchone()
print(f"Total rows: {count:,}")
print(f"Date range: {datetime.fromtimestamp(tmin/1000, IST)} -> {datetime.fromtimestamp(tmax/1000, IST)}")

# Distinct symbols
cur.execute("SELECT DISTINCT sym FROM nifty_ticks ORDER BY sym")
syms = [r[0] for r in cur.fetchall()]
print(f"\nSymbols ({len(syms)}):")
for s in syms:
    cur.execute("SELECT COUNT(*) FROM nifty_ticks WHERE sym=?", (s,))
    print(f"  {s}: {cur.fetchone()[0]:,} rows")

conn.close()
