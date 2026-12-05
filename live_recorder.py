"""Live recorder (PAPER research only: reads public market data, no wallet, no orders).

Why it exists: candle data has no liquidity, no buyer/seller counts and no sign of whether a quiet token could
still be sold. This records them for tokens that were new and liquid, minute by minute, until they die.

    python live_recorder.py --out data/live --minutes 330 --min-liq-usd 5000

Every cycle:  (every --discover-s)  list the newest Solana pools (GeckoTerminal/CoinGecko new_pools) and start
              tracking those with at least --min-liq-usd of liquidity when first seen;
              (every --poll-s)  read the tracked tokens from DexScreener in batches of 30 and write one row each.
A tracked token that DexScreener stops returning gets a row with status "nodata" (so we can tell a dead token
from a quiet one). Tokens are dropped after --track-h hours.  Output: one gzip CSV per run, written at the end
(and on SIGTERM): data/live/rec_<UTC start>.csv.gz, plus a small run summary.
"""
import argparse
import csv
import gzip
import json
import os
import signal
import sys
import time

from history_fetch import discover
from net import http_json

DEX = "https://api.dexscreener.com"
WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
QUOTE_ALLOW = {WSOL, USDC, USDT}      # a deep pool against a junk token is not a market (same list as data.py)
COLS = ["ts", "mint", "symbol", "status", "pair", "price", "liq_usd", "liq_base", "vol_m5", "vol_h1",
        "buys_m5", "sells_m5", "buys_h1", "sells_h1", "chg_m5", "chg_h1", "fdv", "created_ms", "first_seen_ts", "first_liq"]


def _n(x):
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) else None


def parse_pairs(body, chain="solana"):
    """DexScreener answers with a list (tokens/v1) or {"pairs": [...]} (latest/dex). Returns {mint: best pair}:
    the deepest pool against SOL/USDC/USDT that has a usable price."""
    pairs = body if isinstance(body, list) else ((body or {}).get("pairs") if isinstance(body, dict) else None) or []
    best = {}
    for p in pairs:
        if not isinstance(p, dict) or p.get("chainId") != chain:
            continue
        m = (p.get("baseToken") or {}).get("address")
        if not m or (p.get("quoteToken") or {}).get("address") not in QUOTE_ALLOW:
            continue
        try:
            if not float(p.get("priceUsd")) > 0:
                continue
        except (TypeError, ValueError):
            continue
        liq = _n((p.get("liquidity") or {}).get("usd")) or 0.0
        if m not in best or liq > best[m][0]:
            best[m] = (liq, p)
    return {m: p for m, (_, p) in best.items()}


def row_from_pair(ts, mint, p, tr):
    tx = p.get("txns") or {}
    m5, h1 = tx.get("m5") or {}, tx.get("h1") or {}
    v, chg, liq = p.get("volume") or {}, p.get("priceChange") or {}, p.get("liquidity") or {}
    return {"ts": int(ts), "mint": mint, "symbol": (p.get("baseToken") or {}).get("symbol", ""), "status": "ok",
            "pair": p.get("pairAddress", ""), "price": p.get("priceUsd"), "liq_usd": liq.get("usd"), "liq_base": liq.get("base"),
            "vol_m5": v.get("m5"), "vol_h1": v.get("h1"), "buys_m5": m5.get("buys"), "sells_m5": m5.get("sells"),
            "buys_h1": h1.get("buys"), "sells_h1": h1.get("sells"), "chg_m5": chg.get("m5"), "chg_h1": chg.get("h1"),
            "fdv": p.get("fdv"), "created_ms": p.get("pairCreatedAt"), "first_seen_ts": tr["first_seen"], "first_liq": tr["first_liq"]}


class LiveRecorder:
    def __init__(self, out_dir, min_liq_usd=5000.0, track_h=6.0, preset="public", key=None, pages=3,
                 http=None, clock=time.time, sleep=time.sleep, work_dir=None):
        self.out_dir, self.min_liq, self.track_s = out_dir, min_liq_usd, track_h * 3600
        self.preset, self.key, self.pages = preset, key, pages
        self.http = http or http_json
        self.clock, self.sleep = clock, sleep
        self.work = work_dir or os.path.join(out_dir, ".work")
        os.makedirs(self.work, exist_ok=True)
        self.tracked, self.rows, self.stop = {}, [], False
        self.stats = {"polls": 0, "dex_errors": 0, "dex_429": 0, "discover_passes": 0, "tracked_total": 0, "rows": 0}
        self.started = self.clock()

    # -- discovery
    def discover_pass(self):
        seen = discover(os.path.join(self.work, "seen.csv"), 0, self.preset, self.key, http=self.http,
                        sleep=self.sleep, clock=self.clock, pages=self.pages)
        self.stats["discover_passes"] += 1
        added = 0
        for r in seen.values():
            m = r["token"]
            try:
                liq = float(r.get("liq_usd") or 0)
            except ValueError:
                liq = 0.0
            if m not in self.tracked and liq >= self.min_liq:
                self.tracked[m] = {"first_seen": int(float(r.get("seen_ts") or self.clock())), "first_liq": liq}
                added += 1
        self.stats["tracked_total"] += added
        return added

    # -- polling
    def _get(self, url):
        for attempt in range(3):
            try:
                st, body = self.http("GET", url)
            except Exception:
                st, body = 0, None
            if st == 200:
                return body
            if st == 429:
                self.stats["dex_429"] += 1
                self.sleep(15 * 2 ** attempt)
                continue
            break
        self.stats["dex_errors"] += 1
        return None

    def poll(self):
        now = self.clock()
        for m in [m for m, t in self.tracked.items() if now - t["first_seen"] > self.track_s]:
            del self.tracked[m]
        mints = list(self.tracked)
        self.stats["polls"] += 1
        for i in range(0, len(mints), 30):
            chunk = mints[i:i + 30]
            body = self._get(f"{DEX}/tokens/v1/solana/{','.join(chunk)}")
            if body is None:                                   # fall back to the older path once per chunk
                body = self._get(f"{DEX}/latest/dex/tokens/{','.join(chunk)}")
            if body is None:
                continue                                       # request failed: write nothing (unknown, not dead)
            got = parse_pairs(body)
            for m in chunk:
                tr = self.tracked[m]
                if m in got:
                    self.rows.append(row_from_pair(now, m, got[m], tr))
                else:
                    self.rows.append({"ts": int(now), "mint": m, "status": "nodata",
                                      "first_seen_ts": tr["first_seen"], "first_liq": tr["first_liq"]})
        self.stats["rows"] = len(self.rows)

    # -- run loop and output
    def run(self, minutes, poll_s=60.0, discover_s=300.0):
        end = self.clock() + minutes * 60
        next_disc = 0.0
        while not self.stop and self.clock() < end:
            t = self.clock()
            if t >= next_disc:
                try:
                    self.discover_pass()
                except Exception as e:
                    print(f"[recorder] discovery failed: {e!r}")
                next_disc = t + discover_s
            self.poll()
            self.sleep(max(0.0, poll_s - (self.clock() - t)))
        return self.save()

    def save(self):
        os.makedirs(self.out_dir, exist_ok=True)
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(self.started))
        path = os.path.join(self.out_dir, f"rec_{stamp}.csv.gz")
        with gzip.open(path + ".tmp", "wt", newline="") as f:
            w = csv.DictWriter(f, COLS, extrasaction="ignore"); w.writeheader(); w.writerows(self.rows)
        os.replace(path + ".tmp", path)
        with open(os.path.join(self.out_dir, f"rec_{stamp}.json"), "w") as f:
            json.dump({**self.stats, "start_ts": int(self.started), "end_ts": int(self.clock()),
                       "min_liq_usd": self.min_liq, "tracked_at_end": len(self.tracked)}, f)
        return path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/live")
    ap.add_argument("--minutes", type=float, default=330)
    ap.add_argument("--min-liq-usd", type=float, default=5000)
    ap.add_argument("--track-h", type=float, default=6)
    ap.add_argument("--poll-s", type=float, default=60)
    ap.add_argument("--discover-s", type=float, default=300)
    ap.add_argument("--pages", type=int, default=3)
    ap.add_argument("--preset", default="public")
    ap.add_argument("--key")
    a = ap.parse_args()
    rec = LiveRecorder(a.out, a.min_liq_usd, a.track_h, a.preset, a.key, a.pages)
    signal.signal(signal.SIGTERM, lambda *_: setattr(rec, "stop", True))
    path = rec.run(a.minutes, a.poll_s, a.discover_s)
    print(json.dumps(rec.stats), path)


if __name__ == "__main__":
    sys.exit(main())
