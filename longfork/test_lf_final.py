#!/usr/bin/env python3
import argparse
import itertools
import sys
import threading
import time
import random

import psycopg
from psycopg import IsolationLevel

def connect(host, port, *, readonly):
    conn = psycopg.connect(
        host=host, port=port, dbname="postgres",
        user="postgres", password="postgres",
        autocommit=not readonly, connect_timeout=10,
    )
    if readonly:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
    return conn

def setup(host, p_port, s_port, keys):
    cp = connect(host, p_port, readonly=False)
    with cp.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS lf")
        cur.execute("CREATE TABLE lf (k int PRIMARY KEY, n bigint NOT NULL DEFAULT 0)")
        cur.executemany("INSERT INTO lf (k) VALUES (%s)", [(k,) for k in range(keys)])
    cp.close()

    cs = connect(host, s_port, readonly=False)
    with cs.cursor() as cur:
        cur.execute("SELECT pg_is_in_recovery()")
        if not cur.fetchone()[0]:
            sys.exit("error")
        for _ in range(100):
            try:
                cur.execute("SELECT count(*) FROM lf")
                if cur.fetchone()[0] == keys:
                    break
            except Exception:
                pass
            time.sleep(0.1)
        else:
            sys.exit("error no lf table")
    cs.close()
    print("success")

def read_counters(conn):
    tb = time.monotonic()
    with conn.cursor() as cur:
        cur.execute("SELECT k, n FROM lf")
        rows = cur.fetchall()
    conn.commit()
    ta = time.monotonic()
    return dict(rows), tb, ta

def check_fork(obs_p, obs_s):
    p_leads = [k for k in obs_p if obs_p[k] > obs_s.get(k, 0)]
    s_leads = [k for k in obs_p if obs_p[k] < obs_s.get(k, 0)]
    if p_leads and s_leads:
        return p_leads[0], s_leads[0]
    return None

stop = threading.Event()
counter = itertools.count(1)
lock = threading.Lock()
forks = 0      
first_fork = {}  
progress_w = []   
progress_r = [] 

def writer(idx, host, port, keys):
    conn = connect(host, port, readonly=False)
    n = 0
    try:
        with conn.cursor() as cur:
            while not stop.is_set():
                k = next(counter) % keys
                try:
                    for _ in range(10):
                        cur.execute("UPDATE lf SET n = n + 1 WHERE k = %s", (k,))
                        n += 1
                        if n % 256 == 0:
                            progress_w[idx] = n
                except Exception:
                    conn.rollback()
    finally:
        progress_w[idx] = n
        conn.close()

def reader_pair(idx, host, p_port, s_port):
    global forks
    cp = connect(host, p_port, readonly=True)
    cs = connect(host, s_port, readonly=True)
    n = 0
    try:
        while not stop.is_set():
            try:
                if random.random() < 0.5:
                    obs_s, sb, sa = read_counters(cs)
                    obs_p, pb, pa = read_counters(cp)
                else:
                    obs_p, pb, pa = read_counters(cp)
                    obs_s, sb, sa = read_counters(cs)
                n += 1
                if n % 64 == 0:
                    progress_r[idx] = n
            except Exception:
                try: cp.rollback()
                except Exception: pass
                try: cs.rollback()
                except Exception: pass
                continue

            f = check_fork(obs_p, obs_s)
            if f:
                with lock:
                    forks += 1
                    if not first_fork:
                        k1, k2 = f
                        first_fork.update(
                            k1=k1, k2=k2,
                            p={k: obs_p[k] for k in (k1, k2)},
                            s={k: obs_s[k] for k in (k1, k2)},
                            gap_us=round(abs((pb + pa) / 2 - (sb + sa) / 2) * 1e6),
                            overlap=(pb <= sa and sb <= pa),
                        )
    finally:
        progress_r[idx] = n
        cp.close()
        cs.close()

def main():
    ap = argparse.ArgumentParser(description="live fork reproducer")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--primary-port", type=int, default=55432)
    ap.add_argument("--standby-port", type=int, default=55433)
    ap.add_argument("--keys", type=int, default=4, help="число счётчиков")
    ap.add_argument("--writers", type=int, default=24)
    ap.add_argument("--reader-pairs", type=int, default=16)
    ap.add_argument("--duration", type=float, default=240.0, help="секунд")
    ap.add_argument("--stop-on-first", action="store_true", help="остановиться на первой вилке")
    ap.add_argument("--single-node", action="store_true", help="все читать с primary (чтоб без вилок)")
    args = ap.parse_args()

    setup(args.host, args.primary_port, args.standby_port, args.keys)

    global progress_w, progress_r
    progress_w = [0] * args.writers
    progress_r = [0] * args.reader_pairs

    second_port = args.primary_port if args.single_node else args.standby_port
    mode = "single-node" if args.single_node \
        else "cluster"

    threads = []
    for i in range(args.writers):
        threads.append(threading.Thread(
            target=writer, args=(i, args.host, args.primary_port, args.keys)))
    for i in range(args.reader_pairs):
        threads.append(threading.Thread(
            target=reader_pair, args=(i, args.host, args.primary_port, second_port)))

    print(f"[run] mode={mode}")
    print(f"[run] writers={args.writers} reader_pairs={args.reader_pairs} "
          f"keys={args.keys} duration={args.duration}s")
    t0 = time.time()
    for t in threads:
        t.start()

    deadline = t0 + args.duration
    try:
        while time.time() < deadline and not stop.is_set():
            time.sleep(1.0)
            w, s, f = sum(progress_w), sum(progress_r), forks
            print(f"  t={time.time()-t0:4.0f}s  writes={w:<8} sample_pairs={s:<8} forks={f}")
            if args.stop_on_first and f:
                break
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=10)

    dur = time.time() - t0
    print(f"\n[result] за {dur:.1f}s: записей={sum(progress_w)}, "
          f"пар-снимков={sum(progress_r)}, вилок={forks}")
    if first_fork:
        k1, k2, p, s = first_fork["k1"], first_fork["k2"], first_fork["p"], first_fork["s"]
        print("\n  >>> LONG FORK DETECTED <<<")
        print(f"  primary  : k{k1}={p[k1]}  k{k2}={p[k2]}")
        print(f"  standby  : k{k1}={s[k1]}  k{k2}={s[k2]}")
        return 0
    elif args.single_node:
        print("expected")
        return 0
    else:
        print("not found")
        return 2

if __name__ == "__main__":
    sys.exit(main())