#!/usr/bin/env python3
"""
Seed signals_test.db for test runs.

Run AFTER nqCore has started with --spring.profiles.active=mock,test
(Hibernate creates the schema on first boot; this script inserts the seed rows).

Usage:
    python init_test_db.py
"""

import sqlite3, sys, time, urllib.request

TEST_DB  = 'C:/novaquant/data/sqlite/signals_test.db'
BASE     = 'http://localhost:8080'

def wait_for_server(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(BASE + '/api/trades', timeout=3)
            return True
        except Exception:
            time.sleep(2)
    return False

def seed():
    conn = sqlite3.connect(TEST_DB)
    cur  = conn.cursor()

    # SYMBOL — one row, id=1
    cur.execute('''
        INSERT OR IGNORE INTO SYMBOL
            (id, this_week_symbol, rollover_symbol, rollover_complete, rollover_day)
        VALUES (1, '26519', '26519', 0, NULL)
    ''')

    # TRADE_CAPITAL — one row, id=1; mirrors production starting values
    cur.execute('''
        INSERT OR IGNORE INTO TRADE_CAPITAL
            (id, ceiling_to_hit, current_capital, nrml_cost_per_lot,
             possible_lots, risk_per_lot, current_risk_per_lot, defined_risk_per_lot)
        VALUES (1, 1465000.0, 1065000.0, 210000, 2, 0, 2, 400000)
    ''')

    conn.commit()
    conn.close()
    print('Seed complete.')
    print('  SYMBOL      id=1  this_week=26519  rollover=26519  complete=0  day=NULL')
    print('  TRADE_CAPITAL id=1  capital=1065000.0  lots=2')

def main():
    print(f'Waiting for nqCore at {BASE} ...')
    if not wait_for_server():
        print('ERROR: nqCore not reachable after 60s. Start it first:')
        print('  java -jar nqCore-2026.05.jar --spring.profiles.active=mock,test')
        sys.exit(1)
    print('Server up. Seeding test DB ...')
    seed()

if __name__ == '__main__':
    main()
