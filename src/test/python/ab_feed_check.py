"""Checks a running AmiBroker feed consumer against what AbFeedHarness fed it.

Acts as the plugin would: connects, stays idle, sends one S request, then listens.

    python ab_feed_check.py --db TEST.db --ticklog TICKS.csv --since MS [--port 9193]
                            [--idle 7] [--seconds 40]
    python ab_feed_check.py --db TEST.db --host-out HOST.txt

The second form compares the bars the real plugin ended up with (host.exe output) with the
bars the test database holds once the run is over.

The expected bars are computed here from the database rows by a separate implementation of
the bar rules (after tests/feed_sim.py in accelpix-ab-bridge), reading every row.
"""

import argparse
import datetime as dt
import re
import socket
import sqlite3
import sys
import time

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
SYMBOL = "NIFTY-1"
MINUTE = 60_000
failures = []


def check(ok, what):
    print(("  ok    " if ok else "  FAIL  ") + what)
    if not ok:
        failures.append(what)


def in_session(ms):
    t = dt.datetime.fromtimestamp(ms / 1000, IST).time()
    return dt.time(9, 15) <= t < dt.time(16, 0)


def expected_bars(db):
    """start -> [open, high, low, close, volume, cumVolume, oi] from every stored tick."""
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT ts_ms, ltp, vol, oi FROM nifty_ticks WHERE sym = ? ORDER BY ts_ms", (SYMBOL,))
    bars = {}
    prev = None
    for ms, ltp, cum, oi in rows:
        if prev is None or cum < prev:
            base = 0 if in_session(ms) else cum
        else:
            base = prev
        changed = cum != prev
        prev = cum
        if not changed or not in_session(ms):
            continue
        start = ms - ms % MINUTE
        b = bars.get(start)
        if b is None:
            bars[start] = [ltp, ltp, ltp, ltp, cum - base, cum, oi]
        else:
            b[1] = max(b[1], ltp)
            b[2] = min(b[2], ltp)
            b[3] = ltp
            b[4] += cum - base
            b[5] = cum
            b[6] = oi
    conn.close()
    return bars


def fmt(ms):
    return dt.datetime.fromtimestamp(ms / 1000, IST).strftime("%Y-%m-%d %H:%M:%S")


def run_client(args):

    sock = socket.create_connection(("127.0.0.1", args.port), timeout=5)
    sock.settimeout(0.5)
    received = []   # (monotonic seconds, line)
    buf = b""

    def listen(seconds):
        nonlocal buf
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            try:
                data = sock.recv(65536)
            except socket.timeout:
                continue
            if not data:
                check(False, "connection closed by the server")
                return
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                received.append((time.monotonic(), line.decode("ascii")))

    print(f"connected; idle for {args.idle} s")
    listen(args.idle)
    idle_lines = [l for _, l in received]
    check(all(l == "H" for l in idle_lines), f"nothing but heartbeats before the first S ({len(idle_lines)} lines)")
    if args.idle >= 6:
        check(len(idle_lines) >= 1, "a heartbeat arrived within the idle period")

    n_idle = len(received)
    sent_at = time.monotonic()
    sock.sendall(f"S,{SYMBOL},{args.since}\n".encode())
    listen(args.seconds)
    sock.close()

    # Read only now: the harness has been appending to it all along.
    ticks = {}      # (cum, ltp) -> [ms, ...] of live ticks the harness appended
    backlog = 0
    for line in open(args.ticklog):
        phase, ms, ltp, cum, oi = line.strip().split(",")
        if phase == "live":
            ticks.setdefault((int(cum), float(ltp)), []).append(int(ms))
        else:
            backlog += 1

    lines = received[n_idle:]
    bars, tick_lines, end_at, end_index = [], [], None, None
    for i, (at, line) in enumerate(lines):
        f = line.split(",")
        if f[0] == "H" and len(f) == 1:
            continue
        if f[0] == "B" and len(f) == 10 and f[1] == SYMBOL:
            if end_index is not None:
                check(False, "B line after E: " + line)
            bars.append((int(f[2]), float(f[3]), float(f[4]), float(f[5]), float(f[6]),
                         int(f[7]), int(f[8]), int(f[9])))
        elif f[0] == "E" and len(f) == 3 and f[1] == SYMBOL and end_index is None:
            check(int(f[2]) == args.since, f"E echoes sinceMs ({f[2]})")
            end_at, end_index = at, i
        elif f[0] == "T" and len(f) == 6 and f[1] == SYMBOL:
            if end_index is None:
                check(False, "T line before E: " + line)
            tick_lines.append((int(f[2]), float(f[3]), int(f[4]), int(f[5])))
        else:
            check(False, "unexpected line: " + line)
    check(end_index is not None, "replay finished with an E line")
    if end_index is None:
        return
    print(f"replay: {len(bars)} bars in {1000 * (end_at - sent_at):.0f} ms; then {len(tick_lines)} T lines")

    # Heartbeats: one every 5 s, on top of whatever else is sent.
    beats = [at for at, l in received if l == "H"]
    gaps = [b - a for a, b in zip(beats, beats[1:])]
    check(len(beats) >= int((args.idle + args.seconds) / 5) - 1 and (not gaps or max(gaps) < 5.6),
          f"heartbeats every 5 s ({len(beats)} seen, longest gap {max(gaps) if gaps else 0:.2f} s)")

    # Bars: ascending, minute aligned, in session, from the minute containing sinceMs.
    starts = [b[0] for b in bars]
    check(starts == sorted(set(starts)), "bars ascending, one per minute")
    check(all(s % MINUTE == 0 and in_session(s) for s in starts), "bars minute-aligned and inside 09:15-16:00")
    since_minute = args.since - args.since % MINUTE
    check(all(s >= since_minute for s in starts), "no bar before the minute containing sinceMs")

    want = expected_bars(args.db)   # read now: the database has caught up with the replay
    if bars:
        newest = starts[-1]
        want_starts = sorted(s for s in want if since_minute <= s <= newest)
        check(want_starts == starts,
              f"every stored minute from sinceMs on is there ({len(starts)} sent, {len(want_starts)} expected, "
              f"{fmt(starts[0])} .. {fmt(newest)})")
        wrong = [b for b in bars[:-1] if list(b[1:]) != want.get(b[0])]
        check(not wrong, f"{len(bars) - 1} completed bars equal the bars computed from the database"
              + (f"; first difference at {fmt(wrong[0][0])}: got {wrong[0][1:]}, expected {want.get(wrong[0][0])}"
                 if wrong else ""))
        last, last_want = bars[-1], want.get(newest)
        check(last_want is not None and last[1] == last_want[0] and last[6] <= last_want[5],
              "newest bar is the minute in progress as far as the database had it")
        first_of_day = [b for b in bars if dt.datetime.fromtimestamp(b[0] / 1000, IST).time() == dt.time(9, 15)]
        check(all(b[5] == b[6] for b in first_of_day),
              f"09:15 bars count volume from zero ({len(first_of_day)} of them)")

    # Live ticks.
    check(all(t[1] != 11111.0 for t in tick_lines), f"no backlog tick sent as live ({backlog} were in the queue)")
    late = 0
    for ms, ltp, cum, oi in tick_lines:
        written = ticks.get((cum, ltp))
        if written is None or min(abs(ms - w + args.clock_shift) for w in written) > 1500:
            late += 1
    check(late == 0, f"every T line is stamped within 1.5 s of when its tick was written ({late} are not)")

    # A backlog flushed as live would arrive as many ticks stamped at the same moment.
    stamps = sorted(t[0] for t in tick_lines)
    burst = max((sum(1 for s in stamps[i:i + 12] if s - stamps[i] < 200) for i in range(len(stamps))), default=0)
    check(burst <= 4, f"T stamps are spread like the feed, no burst stamped at one moment (most in 200 ms: {burst})")
    if bars and tick_lines:
        replayed_cum = bars[-1][6]
        newest_tick = max(t[0] for t in tick_lines)
        sent_cums = {t[2] for t in tick_lines}
        day = (bars[-1][0] + 19_800_000) // 86_400_000
        missing = sorted(cum for (cum, ltp), written in ticks.items()
                         if cum > replayed_cum and cum not in sent_cums
                         and (min(written) + 19_800_000) // 86_400_000 == day
                         and min(written) - args.clock_shift < newest_tick - 1000)
        traded = sum(1 for (cum, ltp) in ticks if cum > replayed_cum)
        check(not missing, f"no hole between replay and live: every trade after the last replayed bar "
              f"(cumVolume {replayed_cum}) arrived as a T line ({traded} trades, {len(missing)} missing)")
        overlap = sum(1 for t in tick_lines if t[2] <= replayed_cum)
        print(f"  note  {overlap} T lines repeat what the replay already covered (the plugin ignores them)")


def run_host(args):
    want = expected_bars(args.db)
    got = []
    pattern = re.compile(r"^\s*(\d{4})-(\d\d)-(\d\d) (\d\d):(\d\d)\s+O=([\d.]+) H=([\d.]+) L=([\d.]+) "
                         r"C=([\d.]+) V=(\d+) OI=(\d+)")
    final = False
    for line in open(args.host_out, encoding="utf-8", errors="replace"):
        if line.startswith("---"):
            final = True
            continue
        m = pattern.match(line) if final else None
        if m:
            y, mo, d, h, mi = (int(x) for x in m.groups()[:5])
            start = int(dt.datetime(y, mo, d, h, mi, tzinfo=IST).timestamp() * 1000)
            got.append((start, *(float(x) for x in m.groups()[5:9]), int(m.group(10)), int(m.group(11))))
    check(len(got) > 1, f"host.exe ended with {len(got)} bars")
    if len(got) < 2:
        return
    starts = [g[0] for g in got]
    want_starts = sorted(s for s in want if starts[0] <= s <= starts[-1])
    check(want_starts == starts, f"the plugin has every minute the database has, {fmt(starts[0])} .. {fmt(starts[-1])} "
          f"({len(starts)} bars, {len(want_starts)} expected)")
    wrong = []
    for start, o, h, l, c, v, oi in got[:-1]:      # the last one was still forming when host.exe stopped
        w = want.get(start)
        if w is None or any(abs(a - b) > 0.011 for a, b in zip((o, h, l, c), w[:4])) or v != w[4] or oi != w[6]:
            wrong.append((start, (o, h, l, c, v, oi), w))
    check(not wrong, f"{len(got) - 1} completed plugin bars equal the bars computed from the database"
          + (f"; {len(wrong)} differ, first at {fmt(wrong[0][0])}: plugin {wrong[0][1]}, expected {wrong[0][2]}"
             if wrong else ""))
    for start, got_bar, w in wrong[:5]:
        print(f"        {fmt(start)} plugin {got_bar} expected {w}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--ticklog")
    ap.add_argument("--host-out")
    ap.add_argument("--port", type=int, default=9193)
    ap.add_argument("--since", type=int, default=1)
    ap.add_argument("--idle", type=float, default=7)
    ap.add_argument("--seconds", type=float, default=40)
    ap.add_argument("--clock-shift", type=int, default=0,
                    help="ms the consumer's clock is ahead of the tick log's (0 unless they differ)")
    args = ap.parse_args()
    if args.host_out:
        run_host(args)
    else:
        run_client(args)
    print("RESULT: " + ("PASS" if not failures else f"FAIL ({len(failures)})"))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
