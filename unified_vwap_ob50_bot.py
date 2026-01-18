#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
unified_vwap_ob50_bot.py — Unified (scanner+trader) paper bot for Bybit v5 linear

PATCH (stability / "bot didn't sleep" fix):
- Task supervision: store tasks, log any exceptions into file
- WS recv loop: if async-for ends (ws closed) => log + reconnect
- Remove duplicate ping/watchdog spawning inside _scanner_loop
- Add heartbeat loop to confirm bot is alive (and show uptime)
"""

from __future__ import annotations

import asyncio
import aiohttp
import csv
import json
import logging
import math
import os
import signal
import time
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional, Tuple, Set
from collections import deque


# =========================
# Settings
# =========================

@dataclass
class Settings:
    # Bybit v5
    rest_base: str = "https://api.bybit.com"
    ws_public: str = "wss://stream.bybit.com/v5/public/linear"

    # Scheduling
    scan_interval_sec: int = 60
    top_hold_min_sec: int = 10 * 60
    universe_top_by_turnover: int = 60
    desired_cap: int = 20

    # Export current "top/desired" list for human mode (scanner output)
    top_json_file: str = "top_symbols.json"

    allowlist_symbols: Tuple[str, ...] = (
        "BTCUSDT", "ETHUSDT", "SOLUSDT", "AVAXUSDT", "AAVEUSDT",
        "SUIUSDT", "DOTUSDT", "UNIUSDT", "XMRUSDT", "MNTUSDT",
    )
    denylist_symbols: Tuple[str, ...] = (
        "BARDUSDT", "TAOUSDT", "FARTCOINUSDT",
    )

    # Warm-up / windows
    warmup_klines: int = 240
    vwap_window: int = 30
    bw_hist_len: int = 60

    # Trend window (LONG)
    trend_window_min: int = 180
    trend_flat_thr_pct: float = 0.00

    # Fast filters (tickers)
    min_24h_turnover_usdt: float = 5_000_000.0
    max_spread_pct: float = 0.2      # %
    min_price_usdt: float = 0.05

    # Candle/feature filters (keep)
    min_avg_range_1m_pct: float = 0.00
    max_avg_range_1m_pct: float = 5.00
    mean_abs_dev_min_pct: float = 0.00
    mean_abs_dev_max_pct: float = 5.00
    max_dev_max_pct: float = 10
    band_width_min_pct: float = 0.00
    band_width_max_pct: float = 10

    # Bands / entry
    band_k: float = 1.8
    # DEMO/TURBO: widen entry trigger so we can actually see entries in logs/CSV
    entry_buffer_pct: float = 0.20   # %

    # Regime: impulse marker
    imp_move_1m_pct: float = 0.55
    imp_move_3m_pct: float = 1.00
    imp_spread_pct: float = 0.08
    imp_bw_jump_x: float = 1.8
    impulse_window_sec: int = 30 * 60
    expansion_global_impulses_thr: int = 8

    # EXPANSION entry/exit
    exp_requires_move_3m_pct: float = 0.70
    exp_tp_pct: float = 0.45
    exp_max_hold_sec: int = 12 * 60

    # Risk / exits
    sl_hard_pct: float = 0.30
    mean_max_hold_sec: int = 45 * 60
    fee_round_trip_pct: float = 0.08

    # Orderbook metrics
    ob_levels: int = 50
    wall_window_pct: float = 0.20
    wall_z_thr: float = 1.2
    imb_buy_thr: float = 1.00
    imb_sell_thr: float = 1.00
    micro_shift_thr: float = 0.0
    wall_half_life_keep_thr_sec: float = 0
    slope_thr: float = 0

    # WS stability
    ping_sec: int = 20
    watchdog_sec: int = 10
    ws_stale_sec: int = 60
    reconnect_backoff_sec: int = 2

    # REST
    request_timeout_sec: int = 15
    max_concurrent_kline_requests: int = 8

    # IO
    # IMPORTANT: use paths relative to this script so files don't "disappear" when запуск из другого cwd (tmux).
    _base_dir: str = field(default_factory=lambda: os.path.dirname(os.path.abspath(__file__)))
    csv_file: str = field(default_factory=lambda: os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades_ob50.csv"))
    log_file: str = field(default_factory=lambda: os.path.join(os.path.dirname(os.path.abspath(__file__)), "unified_vwap_ob50.log"))
    profile_file: str = field(default_factory=lambda: os.path.join(os.path.dirname(os.path.abspath(__file__)), "symbol_profiles.json"))
    # Export current scan top list for manual trading/monitoring
    top_json_file: str = field(default_factory=lambda: os.path.join(os.path.dirname(os.path.abspath(__file__)), "top_symbols.json"))
    no_trade_log_every_sec: int = 180

    # Heartbeat (new)
    hb_sec: int = 120


SET = Settings()


# =========================
# Logging
# =========================

def setup_logging() -> None:
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)

    fmt = logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # IMPORTANT: append mode
    fh = logging.FileHandler(SET.log_file, encoding="utf-8", mode="a")
    fh.setLevel(logging.INFO)
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)
    logger.addHandler(ch)


log = logging.getLogger("VWAP_OB50")


# =========================
# Helpers
# =========================

def f(x: Any, default: float = 0.0) -> float:
    try:
        if x is None:
            return default
        return float(x)
    except Exception:
        return default

def safe_div(a: float, b: float, default: float = 0.0) -> float:
    if b == 0:
        return default
    return a / b

def clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else hi if x > hi else x

def pct_move(a: float, b: float) -> float:
    return abs(a - b) / b * 100.0 if b else 0.0

def mean_std(vals: List[float]) -> Tuple[float, float]:
    if not vals:
        return 0.0, 0.0
    m = sum(vals) / len(vals)
    if len(vals) < 2:
        return m, 0.0
    var = sum((x - m) ** 2 for x in vals) / (len(vals) - 1)
    return m, var ** 0.5

def ts() -> float:
    return time.time()

def exit_group(reason: str) -> str:
    if reason == "VWAP":
        return "VWAP"
    if reason.startswith("SL_HARD"):
        return "SL"
    if reason.startswith("TP_EXP"):
        return "TP"
    if reason.startswith("TIMEOUT("):
        return "TIMEOUT"
    if reason.startswith("IMP_"):
        return "IMPULSE"
    return "OTHER"


# =========================
# Data structures
# =========================

@dataclass
class Candle:
    start: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass
class TrendInfo:
    trend: str
    mean_dev_signed_long_pct: float


@dataclass
class OBMetrics:
    spread_pct: float = 0.0
    imb10: float = 1.0
    imb25: float = 1.0
    micro_shift_pct: float = 0.0
    bid_wall_z: float = 0.0
    ask_wall_z: float = 0.0
    bid_wall_decay: float = 1.0
    ask_wall_decay: float = 1.0
    bid_wall_half_life_sec: float = 0.0
    ask_wall_half_life_sec: float = 0.0
    slope_bid: float = 0.0
    slope_ask: float = 0.0
    lad_buy: float = 0.0
    lad_sell: float = 0.0


@dataclass
class Features:
    vwap: float
    upper: float
    lower: float
    mean_abs_dev_pct: float
    max_dev_pct: float
    mean_dev_signed_pct: float
    band_width_pct: float
    bw_z: float
    avg_range_1m_pct: float
    last_dev_signed_pct: float
    move_1m_pct: float
    move_3m_pct: float


@dataclass
class Position:
    trade_id: int
    symbol: str
    side: str
    regime: str
    entry_ts: float
    entry_price_exec: float

    entry_vwap: float
    entry_upper: float
    entry_lower: float
    entry_mean_abs_dev_pct: float
    entry_mean_dev_signed_pct: float
    entry_last_dev_signed_pct: float
    entry_band_width_pct: float
    entry_bw_z: float
    entry_distance_pct: float
    entry_avg_range_1m_pct: float
    entry_move_1m_pct: float
    entry_move_3m_pct: float

    entry_spread_pct: float
    entry_imb10: float
    entry_imb25: float
    entry_micro_shift_pct: float
    entry_bid_wall_z: float
    entry_ask_wall_z: float
    entry_bid_wall_decay: float
    entry_ask_wall_decay: float
    entry_bid_wall_half_life_sec: float
    entry_ask_wall_half_life_sec: float
    entry_slope_bid: float
    entry_slope_ask: float
    entry_lad_buy: float
    entry_lad_sell: float

    entry_impulses_30m_global: int

    mfe_pct: float = 0.0
    mae_pct: float = 0.0


@dataclass
class WallTrack:
    side: str
    price: float = 0.0
    start_size: float = 0.0
    start_ts: float = 0.0
    last_size: float = 0.0
    half_life_sec: float = 0.0


@dataclass
class SymbolState:
    bid1: float = 0.0
    ask1: float = 0.0
    bid1_sz: float = 0.0
    ask1_sz: float = 0.0

    bids: List[Tuple[float, float]] = field(default_factory=list)
    asks: List[Tuple[float, float]] = field(default_factory=list)

    candles: deque[Candle] = field(default_factory=lambda: deque(maxlen=SET.warmup_klines))
    last_closes: deque[float] = field(default_factory=lambda: deque(maxlen=4))
    bw_hist: deque[float] = field(default_factory=lambda: deque(maxlen=SET.bw_hist_len))

    position: Optional[Position] = None
    top_hold_until_ts: float = 0.0

    last_no_trade_log: Dict[str, float] = field(default_factory=dict)

    bid_wall: WallTrack = field(default_factory=lambda: WallTrack(side="bid"))
    ask_wall: WallTrack = field(default_factory=lambda: WallTrack(side="ask"))

    last_kline_start: int = 0
    obm: OBMetrics = field(default_factory=OBMetrics)

    # trend cache (чтобы не дергать REST на каждом confirm-candle)
    trend_cache: Optional[TrendInfo] = None
    trend_cache_ts: float = 0.0

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass
class Candidate:
    symbol: str
    score: float
    last_price: float
    spread_pct: float
    turnover: float
    trend: TrendInfo


# =========================
# Persistent profiles (simple self-learning) — unchanged
# =========================

@dataclass
class ProfileAgg:
    n: int = 0
    sum_pnl: float = 0.0
    win: int = 0
    loss: int = 0
    avg_imb10: float = 0.0
    avg_micro: float = 0.0
    avg_wallz_bid: float = 0.0
    avg_wallz_ask: float = 0.0

@dataclass
class SymbolProfile:
    symbol: str
    mean: ProfileAgg = field(default_factory=ProfileAgg)
    exp: ProfileAgg = field(default_factory=ProfileAgg)

def _agg_update(agg: ProfileAgg, pnl_net: float, obm: OBMetrics) -> None:
    agg.n += 1
    agg.sum_pnl += pnl_net
    if pnl_net >= 0:
        agg.win += 1
    else:
        agg.loss += 1

    def ra(prev: float, x: float, n: int) -> float:
        return prev + (x - prev) / max(1, n)

    agg.avg_imb10 = ra(agg.avg_imb10, obm.imb10, agg.n)
    agg.avg_micro = ra(agg.avg_micro, obm.micro_shift_pct, agg.n)
    agg.avg_wallz_bid = ra(agg.avg_wallz_bid, obm.bid_wall_z, agg.n)
    agg.avg_wallz_ask = ra(agg.avg_wallz_ask, obm.ask_wall_z, agg.n)


# =========================
# Bybit REST client
# =========================

class BybitPublicClient:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session

    async def _get(self, path: str, params: Dict[str, Any]) -> Dict[str, Any]:
        url = SET.rest_base.rstrip("/") + path
        timeout = aiohttp.ClientTimeout(total=SET.request_timeout_sec)
        async with self.session.get(url, params=params, timeout=timeout) as r:
            return await r.json(content_type=None)

    async def get_linear_tickers(self) -> List[Dict[str, Any]]:
        data = await self._get("/v5/market/tickers", {"category": "linear"})
        if data.get("retCode") != 0:
            raise RuntimeError(f"tickers retCode={data.get('retCode')} retMsg={data.get('retMsg')}")
        return (data.get("result", {}) or {}).get("list", []) or []

    async def get_kline_1m(self, symbol: str, limit: int) -> List[List[str]]:
        data = await self._get("/v5/market/kline", {
            "category": "linear",
            "symbol": symbol,
            "interval": "1",
            "limit": str(limit),
        })
        if data.get("retCode") != 0:
            raise RuntimeError(f"kline {symbol} retCode={data.get('retCode')} retMsg={data.get('retMsg')}")
        return (data.get("result", {}) or {}).get("list", []) or []


# =========================
# Bot
# =========================

class UnifiedVWAPOB50Bot:
    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None
        self.rest: Optional[BybitPublicClient] = None
        self.ws: Optional[aiohttp.ClientWebSocketResponse] = None

        self.states: Dict[str, SymbolState] = {}
        self.subscribed_symbols: Set[str] = set()
        self.subscribed_topics: Set[str] = set()

        self.sem_kline = asyncio.Semaphore(SET.max_concurrent_kline_requests)

        # liveness
        self.last_msg_ts: float = ts()
        self.started_ts: float = ts()
        self._reconnect_lock = asyncio.Lock()
        self._closing: bool = False

        # tasks supervision
        self._tasks: List[asyncio.Task] = []

        # global impulses
        self.global_impulse_ts: deque[float] = deque()

        # trade id
        self._trade_id_seq: int = 0

        # profiles
        self.profiles: Dict[str, SymbolProfile] = {}
        self._load_profiles()

        # CSV
        file_exists = os.path.exists(SET.csv_file) and os.path.getsize(SET.csv_file) > 0
        self.csv = open(SET.csv_file, "a", newline="", encoding="utf-8")
        self.writer = csv.writer(self.csv)
        if not file_exists:
            self.writer.writerow([
                "trade_id", "symbol", "side", "regime",
                "entry_ts", "exit_ts",
                "entry_price_exec", "exit_price_exec",
                "pnl_gross_pct", "pnl_net_pct",
                "hold_sec", "exit_reason", "exit_group",
                "mfe_pct", "mae_pct",
                "entry_vwap", "entry_upper", "entry_lower",
                "entry_mean_abs_dev_pct", "entry_mean_dev_signed_pct", "entry_last_dev_signed_pct",
                "entry_band_width_pct", "entry_bw_z", "entry_distance_pct",
                "entry_avg_range_1m_pct", "entry_move_1m_pct", "entry_move_3m_pct",
                "entry_spread_pct", "entry_imb10", "entry_imb25", "entry_micro_shift_pct",
                "entry_bid_wall_z", "entry_ask_wall_z",
                "entry_bid_wall_decay", "entry_ask_wall_decay",
                "entry_bid_wall_half_life_sec", "entry_ask_wall_half_life_sec",
                "entry_slope_bid", "entry_slope_ask",
                "entry_lad_buy", "entry_lad_sell",
                "entry_impulses_30m_global",
            ])
            self.csv.flush()

    # ---------- task supervision ----------

    def _spawn(self, coro, name: str) -> None:
        t = asyncio.create_task(coro, name=name)

        def _done(task: asyncio.Task):
            try:
                exc = task.exception()
            except asyncio.CancelledError:
                return
            except Exception as e:
                log.error("[TASK_EXCEPTION_CHECK_FAIL] %s name=%s", e, name)
                return
            if exc:
                log.exception("[TASK_DIED] name=%s err=%s", name, exc)

        t.add_done_callback(_done)
        self._tasks.append(t)

    # ---------- profiles ----------

    def _load_profiles(self) -> None:
        if not os.path.exists(SET.profile_file):
            return
        try:
            with open(SET.profile_file, "r", encoding="utf-8") as f_in:
                raw = json.load(f_in) or {}
            for sym, p in raw.items():
                sp = SymbolProfile(symbol=sym)
                if "mean" in p:
                    sp.mean = ProfileAgg(**p["mean"])
                if "exp" in p:
                    sp.exp = ProfileAgg(**p["exp"])
                self.profiles[sym] = sp
        except Exception as e:
            log.warning("[PROFILE_LOAD_FAIL] %s", e)

    def _save_profiles(self) -> None:
        try:
            raw = {sym: {"symbol": sp.symbol, "mean": asdict(sp.mean), "exp": asdict(sp.exp)} for sym, sp in self.profiles.items()}
            tmp = SET.profile_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f_out:
                json.dump(raw, f_out, ensure_ascii=False, indent=2)
            os.replace(tmp, SET.profile_file)
        except Exception as e:
            log.warning("[PROFILE_SAVE_FAIL] %s", e)

    def _profile_for(self, symbol: str) -> SymbolProfile:
        if symbol not in self.profiles:
            self.profiles[symbol] = SymbolProfile(symbol=symbol)
        return self.profiles[symbol]

    # ---------- lifecycle ----------

    async def start(self) -> None:
        self.started_ts = ts()
        self.session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=120, ttl_dns_cache=300))
        self.rest = BybitPublicClient(self.session)
        await self._connect_ws()

        self._spawn(self._recv_loop(), "recv_loop")
        self._spawn(self._ping_loop(), "ping_loop")
        self._spawn(self._watchdog_loop(), "watchdog_loop")
        self._spawn(self._scanner_loop(), "scanner_loop")
        self._spawn(self._hb_loop(), "hb_loop")

        log.info("[BOOT] started pid=%s cwd=%s", os.getpid(), os.getcwd())
        log.info("[BOOT] entry_buffer_pct=%.3f%% band_k=%.2f max_spread_pct=%.3f%%", SET.entry_buffer_pct, SET.band_k, SET.max_spread_pct)
        log.info("[BOOT] files: log=%s csv=%s top=%s profiles=%s", SET.log_file, SET.csv_file, SET.top_json_file, SET.profile_file)

    async def stop(self) -> None:
        self._closing = True
        for t in self._tasks:
            if not t.done():
                t.cancel()
        try:
            if self.ws:
                await self.ws.close()
        finally:
            if self.session:
                await self.session.close()
            self.csv.close()
            self._save_profiles()

    async def _connect_ws(self) -> None:
        assert self.session is not None
        self.ws = await self.session.ws_connect(SET.ws_public, heartbeat=None, autoping=False)
        self.last_msg_ts = ts()
        log.info("[WS_CONNECTED] ok")

    async def _hb_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(SET.hb_sec)
            uptime = int(ts() - self.started_ts)
            age = ts() - self.last_msg_ts
            subs = len(self.subscribed_symbols)
            open_pos = sum(1 for st in self.states.values() if st.position is not None)
            log.info("[HB] uptime=%ss subs=%d open_pos=%d last_msg_age=%.1fs", uptime, subs, open_pos, age)

    # ---------- no-trade logging ----------

    def _rate_limited_no_trade(self, symbol: str, reason: str, extra: str = "") -> None:
        st = self.states.get(symbol)
        if not st:
            return
        t = ts()
        last = st.last_no_trade_log.get(reason, 0.0)
        if t - last >= SET.no_trade_log_every_sec:
            st.last_no_trade_log[reason] = t
            msg = f"[NO_TRADE] {symbol} {reason}"
            if extra:
                msg += " " + extra
            log.info(msg)

    # ---------- best prices ----------

    def _mid(self, st: SymbolState) -> float:
        if st.bid1 > 0 and st.ask1 > 0 and st.ask1 >= st.bid1:
            return (st.bid1 + st.ask1) / 2.0
        return 0.0

    def _entry_exec_price(self, st: SymbolState, side: str) -> float:
        if st.bid1 <= 0 or st.ask1 <= 0:
            return 0.0
        return st.ask1 if side == "BUY" else st.bid1

    def _exit_exec_price(self, st: SymbolState, side: str) -> float:
        if st.bid1 <= 0 or st.ask1 <= 0:
            return 0.0
        return st.bid1 if side == "BUY" else st.ask1

    # ---------- impulses / regime ----------

    def _prune_impulses(self) -> None:
        cutoff = ts() - SET.impulse_window_sec
        while self.global_impulse_ts and self.global_impulse_ts[0] < cutoff:
            self.global_impulse_ts.popleft()

    def _impulses_30m_global(self) -> int:
        self._prune_impulses()
        return len(self.global_impulse_ts)

    def _is_expansion_regime(self) -> bool:
        return self._impulses_30m_global() >= SET.expansion_global_impulses_thr

    # ---------- VWAP features ----------

    def compute_features(self, st: SymbolState, mid: float) -> Optional[Features]:
        if len(st.candles) < SET.vwap_window:
            return None
        candles = list(st.candles)[-SET.vwap_window:]
        closes = [c.close for c in candles]
        if not closes:
            return None

        pv = vv = 0.0
        ranges = []
        for c in candles:
            typical = (c.high + c.low + c.close) / 3.0
            pv += typical * c.volume
            vv += c.volume
            rng_pct = safe_div((c.high - c.low), c.close) * 100.0 if c.close > 0 else 0.0
            ranges.append(rng_pct)

        vwap = safe_div(pv, vv, default=closes[-1])
        if vwap <= 0:
            return None

        dev_abs = [abs(x - vwap) / vwap * 100.0 for x in closes]
        mean_abs_dev_pct = sum(dev_abs) / len(dev_abs)
        max_dev_pct = max(dev_abs)

        mean_close = sum(closes) / len(closes)
        mean_dev_signed_pct = (mean_close - vwap) / vwap * 100.0

        upper = vwap * (1.0 + SET.band_k * mean_abs_dev_pct / 100.0)
        lower = vwap * (1.0 - SET.band_k * mean_abs_dev_pct / 100.0)
        band_width_pct = (upper - lower) / vwap * 100.0

        st.bw_hist.append(band_width_pct)
        bw_m, bw_s = mean_std(list(st.bw_hist))
        bw_z = (band_width_pct - bw_m) / bw_s if bw_s > 1e-9 else 0.0

        avg_range_1m_pct = sum(ranges) / len(ranges) if ranges else 0.0

        last_dev_signed_pct = (mid - vwap) / vwap * 100.0 if mid > 0 else 0.0

        move_1m = pct_move(st.last_closes[-1], st.last_closes[-2]) if len(st.last_closes) >= 2 else 0.0
        move_3m = pct_move(st.last_closes[-1], st.last_closes[-4]) if len(st.last_closes) >= 4 else 0.0

        return Features(
            vwap=vwap, upper=upper, lower=lower,
            mean_abs_dev_pct=mean_abs_dev_pct,
            max_dev_pct=max_dev_pct,
            mean_dev_signed_pct=mean_dev_signed_pct,
            band_width_pct=band_width_pct,
            bw_z=bw_z,
            avg_range_1m_pct=avg_range_1m_pct,
            last_dev_signed_pct=last_dev_signed_pct,
            move_1m_pct=move_1m,
            move_3m_pct=move_3m,
        )

    # ---------- trend (long window) ----------

    async def compute_trend(self, symbol: str) -> Optional[TrendInfo]:
        if not self.rest:
            return None
        # === trend cache (60s) ===
        st = self.states.setdefault(symbol, SymbolState())
        if st and st.trend_cache and (ts() - st.trend_cache_ts) < 60.0:
            return st.trend_cache

        limit = max(SET.trend_window_min, SET.vwap_window, 60)
        async with self.sem_kline:
            try:
                raw = await self.rest.get_kline_1m(symbol, limit=limit)
            except Exception:
                return None

        if not raw:
            return None

        rows = list(reversed(raw))
        closes: List[float] = []
        highs: List[float] = []
        lows: List[float] = []
        vols: List[float] = []

        for r in rows[-SET.trend_window_min:]:
            if len(r) < 7:
                continue
            h = f(r[2]); l = f(r[3]); c = f(r[4]); v = f(r[5])
            if c <= 0:
                continue
            highs.append(h); lows.append(l); closes.append(c); vols.append(max(v, 0.0))

        if len(closes) < int(SET.trend_window_min * 0.8):
            return None

        pv = vv = 0.0
        for i in range(len(closes)):
            typical = (highs[i] + lows[i] + closes[i]) / 3.0
            pv += typical * vols[i]
            vv += vols[i]
        vwap = safe_div(pv, vv, default=closes[-1])
        if vwap <= 0:
            return None

        mean_close = sum(closes) / len(closes)
        mean_dev_signed_long = (mean_close - vwap) / vwap * 100.0

        if abs(mean_dev_signed_long) < SET.trend_flat_thr_pct:
            trend = TrendInfo(trend="FLAT", mean_dev_signed_long_pct=mean_dev_signed_long)
        else:
            trend = TrendInfo(
                trend="UP" if mean_dev_signed_long > 0 else "DOWN",
                mean_dev_signed_long_pct=mean_dev_signed_long
            )

        # write cache
        if st:
            st.trend_cache = trend
            st.trend_cache_ts = ts()

        return trend

    # ---------- orderbook metrics (7) ----------

    def _update_best_from_depth(self, st: SymbolState) -> None:
        if st.bids:
            st.bid1, st.bid1_sz = st.bids[0]
        if st.asks:
            st.ask1, st.ask1_sz = st.asks[0]

    def _sum_sizes(self, levels: List[Tuple[float, float]], n: int) -> float:
        return sum(sz for _, sz in levels[:max(0, n)])

    def _calc_imbalance(self, st: SymbolState, n: int) -> float:
        b = self._sum_sizes(st.bids, n)
        a = self._sum_sizes(st.asks, n)
        return safe_div(b, a, default=1.0)

    def _calc_micro_shift(self, st: SymbolState) -> float:
        mid = self._mid(st)
        if mid <= 0 or st.bid1 <= 0 or st.ask1 <= 0:
            return 0.0
        denom = (st.bid1_sz + st.ask1_sz)
        if denom <= 0:
            return 0.0
        micro = (st.ask1 * st.bid1_sz + st.bid1 * st.ask1_sz) / denom
        return (micro - mid) / mid * 100.0

    def _wall_in_window(self, levels: List[Tuple[float, float]], mid: float, side: str) -> Tuple[float, float]:
        """
        Returns (wall_price, wall_size) for max size within ±wall_window_pct from mid.
        - bid: prices in [mid*(1-w), mid]
        - ask: prices in [mid, mid*(1+w)]
        """
        if mid <= 0 or not levels:
            return 0.0, 0.0
        w = SET.wall_window_pct / 100.0
        lo = mid * (1.0 - w)
        hi = mid * (1.0 + w)

        best_p = 0.0
        best_sz = 0.0
        if side == "bid":
            for p, sz in levels:
                if p < lo or p > mid:
                    continue
                if sz > best_sz:
                    best_sz = sz
                    best_p = p
        else:
            for p, sz in levels:
                if p < mid or p > hi:
                    continue
                if sz > best_sz:
                    best_sz = sz
                    best_p = p
        return best_p, best_sz

    def _wall_z(self, levels: List[Tuple[float, float]], wall_sz: float) -> float:
        if not levels:
            return 0.0
        avg = sum(sz for _, sz in levels[:min(len(levels), 25)]) / max(1, min(len(levels), 25))
        return safe_div(wall_sz, avg, default=0.0)

    def _update_wall_track(self, track: WallTrack, wall_price: float, wall_sz: float) -> None:
        t = ts()
        if wall_price <= 0 or wall_sz <= 0:
            # reset softly
            track.price = 0.0
            track.start_size = 0.0
            track.last_size = 0.0
            track.start_ts = 0.0
            track.half_life_sec = 0.0
            return

        # new wall or moved -> reset start
        if track.price != wall_price or track.start_size <= 0:
            track.price = wall_price
            track.start_size = wall_sz
            track.last_size = wall_sz
            track.start_ts = t
            track.half_life_sec = 0.0
            return

        # same wall: update
        track.last_size = wall_sz
        if track.half_life_sec <= 0 and track.start_size > 0:
            if wall_sz <= 0.5 * track.start_size:
                track.half_life_sec = max(0.0, t - track.start_ts)

    def _calc_slope(self, st: SymbolState) -> Tuple[float, float]:
        # 1..5 vs 6..25
        near_b = self._sum_sizes(st.bids, 5)
        far_b = sum(sz for _, sz in st.bids[5:25]) if len(st.bids) > 5 else 0.0
        near_a = self._sum_sizes(st.asks, 5)
        far_a = sum(sz for _, sz in st.asks[5:25]) if len(st.asks) > 5 else 0.0
        slope_bid = safe_div(near_b, far_b, default=0.0)
        slope_ask = safe_div(near_a, far_a, default=0.0)
        return slope_bid, slope_ask

    def _calc_lad(self, st: SymbolState, ft: Optional[Features]) -> Tuple[float, float]:
        # distance to band triggers normalized by near depth
        if not ft:
            return 0.0, 0.0
        mid = self._mid(st)
        if mid <= 0:
            return 0.0, 0.0

        buf = SET.entry_buffer_pct / 100.0
        lower_trig = ft.lower * (1.0 + buf)
        upper_trig = ft.upper * (1.0 - buf)

        # for BUY: if mid above lower_trig, distance is mid-lower_trig; else 0
        dist_buy = max(0.0, mid - lower_trig) / mid * 100.0
        dist_sell = max(0.0, upper_trig - mid) / mid * 100.0

        near_bid = self._sum_sizes(st.bids, 10)
        near_ask = self._sum_sizes(st.asks, 10)

        lad_buy = safe_div(dist_buy, near_bid, default=0.0)
        lad_sell = safe_div(dist_sell, near_ask, default=0.0)
        return lad_buy, lad_sell

    def update_ob_metrics(self, symbol: str, ft: Optional[Features]) -> None:
        st = self.states.get(symbol)
        if not st:
            return

        mid = self._mid(st)
        if mid <= 0:
            return

        obm = st.obm

        # 1) spread
        obm.spread_pct = (st.ask1 - st.bid1) / mid * 100.0 if st.ask1 > 0 and st.bid1 > 0 else 0.0

        # 2) imbalance
        obm.imb10 = self._calc_imbalance(st, 10)
        obm.imb25 = self._calc_imbalance(st, 25)

        # 3) micro shift
        obm.micro_shift_pct = self._calc_micro_shift(st)

        # 4) walls
        bid_wall_p, bid_wall_sz = self._wall_in_window(st.bids, mid, "bid")
        ask_wall_p, ask_wall_sz = self._wall_in_window(st.asks, mid, "ask")
        obm.bid_wall_z = self._wall_z(st.bids, bid_wall_sz)
        obm.ask_wall_z = self._wall_z(st.asks, ask_wall_sz)

        # 5) wall consumption
        self._update_wall_track(st.bid_wall, bid_wall_p, bid_wall_sz)
        self._update_wall_track(st.ask_wall, ask_wall_p, ask_wall_sz)

        obm.bid_wall_decay = safe_div(st.bid_wall.last_size, st.bid_wall.start_size, default=1.0) if st.bid_wall.start_size > 0 else 1.0
        obm.ask_wall_decay = safe_div(st.ask_wall.last_size, st.ask_wall.start_size, default=1.0) if st.ask_wall.start_size > 0 else 1.0
        obm.bid_wall_half_life_sec = st.bid_wall.half_life_sec
        obm.ask_wall_half_life_sec = st.ask_wall.half_life_sec

        # 6) slope
        obm.slope_bid, obm.slope_ask = self._calc_slope(st)

        # 7) LAD
        obm.lad_buy, obm.lad_sell = self._calc_lad(st, ft)

    # ---------- impulse marker (per symbol) ----------

    def impulse_reason(self, st: SymbolState, ft: Features) -> Optional[str]:
        if ft.move_1m_pct > SET.imp_move_1m_pct:
            return f"IMP_MOVE_1M({ft.move_1m_pct:.3f}%)"
        if ft.move_3m_pct > SET.imp_move_3m_pct:
            return f"IMP_MOVE_3M({ft.move_3m_pct:.3f}%)"
        if st.obm.spread_pct > SET.imp_spread_pct:
            return f"IMP_SPREAD({st.obm.spread_pct:.3f}%)"

        bw_avg = sum(st.bw_hist) / len(st.bw_hist) if st.bw_hist else ft.band_width_pct
        if bw_avg > 0 and ft.band_width_pct > bw_avg * SET.imp_bw_jump_x:
            return f"IMP_BW_JUMP({ft.band_width_pct:.3f}%>{bw_avg:.3f}%*{SET.imp_bw_jump_x})"
        return None

    # ---------- entry confirmations using orderbook ----------

    def _confirm_buy_mean(self, st: SymbolState) -> bool:
        obm = st.obm
        # Need support/absorption below:
        ok_imb = obm.imb10 >= SET.imb_buy_thr
        ok_micro = obm.micro_shift_pct >= SET.micro_shift_thr
        ok_wall = obm.bid_wall_z >= SET.wall_z_thr
        ok_absorb = (obm.bid_wall_half_life_sec >= SET.wall_half_life_keep_thr_sec) or (obm.bid_wall_decay > 0.75)
        ok_slope = obm.slope_bid >= SET.slope_thr
        return ok_imb and ok_micro and ok_wall and ok_absorb and ok_slope

    def _confirm_sell_mean(self, st: SymbolState) -> bool:
        obm = st.obm
        ok_imb = obm.imb10 <= SET.imb_sell_thr
        ok_micro = obm.micro_shift_pct <= -SET.micro_shift_thr
        ok_wall = obm.ask_wall_z >= SET.wall_z_thr
        ok_absorb = (obm.ask_wall_half_life_sec >= SET.wall_half_life_keep_thr_sec) or (obm.ask_wall_decay > 0.75)
        ok_slope = obm.slope_ask >= SET.slope_thr
        return ok_imb and ok_micro and ok_wall and ok_absorb and ok_slope

    def _confirm_buy_breakout(self, st: SymbolState, ft: Features) -> bool:
        obm = st.obm
        # For breakout UP: asks above should be "consumed" (fast decay) and pressure should be up
        ok_micro = obm.micro_shift_pct > 0.0
        ok_imb = obm.imb25 >= 1.05
        ok_wall_clear = (obm.ask_wall_z < SET.wall_z_thr) or (obm.ask_wall_half_life_sec > 0 and obm.ask_wall_half_life_sec < SET.wall_half_life_keep_thr_sec)
        ok_move = ft.move_3m_pct >= SET.exp_requires_move_3m_pct
        return ok_micro and ok_imb and ok_wall_clear and ok_move

    def _confirm_sell_breakout(self, st: SymbolState, ft: Features) -> bool:
        obm = st.obm
        ok_micro = obm.micro_shift_pct < 0.0
        ok_imb = obm.imb25 <= 0.95
        ok_wall_clear = (obm.bid_wall_z < SET.wall_z_thr) or (obm.bid_wall_half_life_sec > 0 and obm.bid_wall_half_life_sec < SET.wall_half_life_keep_thr_sec)
        ok_move = ft.move_3m_pct >= SET.exp_requires_move_3m_pct
        return ok_micro and ok_imb and ok_wall_clear and ok_move

    # ---------- trades bookkeeping ----------

    def _next_trade_id(self) -> int:
        self._trade_id_seq += 1
        return self._trade_id_seq

    def _update_mfe_mae(self, pos: Position, px_mark: float) -> None:
        if pos.entry_price_exec <= 0 or px_mark <= 0:
            return
        pnl = (px_mark - pos.entry_price_exec) / pos.entry_price_exec * 100.0
        if pos.side == "SELL":
            pnl = -pnl
        pos.mfe_pct = max(pos.mfe_pct, pnl)
        pos.mae_pct = min(pos.mae_pct, pnl)

    def _write_exit(self, st: SymbolState, pos: Position, exit_px_exec: float, reason: str) -> None:
        exit_ts = ts()
        hold_sec = int(exit_ts - pos.entry_ts)

        pnl_gross = (exit_px_exec - pos.entry_price_exec) / pos.entry_price_exec * 100.0 if pos.entry_price_exec > 0 else 0.0
        if pos.side == "SELL":
            pnl_gross = -pnl_gross
        pnl_net = pnl_gross - SET.fee_round_trip_pct

        self.writer.writerow([
            pos.trade_id, pos.symbol, pos.side, pos.regime,
            round(pos.entry_ts, 3), round(exit_ts, 3),
            pos.entry_price_exec, exit_px_exec,
            round(pnl_gross, 6), round(pnl_net, 6),
            hold_sec, reason, exit_group(reason),
            round(pos.mfe_pct, 6), round(pos.mae_pct, 6),

            pos.entry_vwap, pos.entry_upper, pos.entry_lower,
            round(pos.entry_mean_abs_dev_pct, 6), round(pos.entry_mean_dev_signed_pct, 6), round(pos.entry_last_dev_signed_pct, 6),
            round(pos.entry_band_width_pct, 6), round(pos.entry_bw_z, 6), round(pos.entry_distance_pct, 6),
            round(pos.entry_avg_range_1m_pct, 6), round(pos.entry_move_1m_pct, 6), round(pos.entry_move_3m_pct, 6),

            round(pos.entry_spread_pct, 6), round(pos.entry_imb10, 6), round(pos.entry_imb25, 6), round(pos.entry_micro_shift_pct, 6),
            round(pos.entry_bid_wall_z, 6), round(pos.entry_ask_wall_z, 6),
            round(pos.entry_bid_wall_decay, 6), round(pos.entry_ask_wall_decay, 6),
            round(pos.entry_bid_wall_half_life_sec, 6), round(pos.entry_ask_wall_half_life_sec, 6),
            round(pos.entry_slope_bid, 6), round(pos.entry_slope_ask, 6),
            round(pos.entry_lad_buy, 10), round(pos.entry_lad_sell, 10),

            pos.entry_impulses_30m_global,
        ])
        self.csv.flush()

        # update profile
        prof = self._profile_for(pos.symbol)
        # use current ob metrics snapshot for agg update (closest to entry idea)
        obm_now = st.obm
        if pos.regime == "MEAN":
            _agg_update(prof.mean, pnl_net, obm_now)
        else:
            _agg_update(prof.exp, pnl_net, obm_now)
        self._save_profiles()

        log.info("[EXIT] %s %s %s pnl_net=%.4f%% hold=%ss reason=%s mfe=%.3f%% mae=%.3f%%",
                 pos.symbol, pos.side, pos.regime, pnl_net, hold_sec, reason, pos.mfe_pct, pos.mae_pct)

    # ---------- core strategy (on confirm candle) ----------

    async def on_confirm_candle(self, symbol: str) -> None:
        st = self.states.get(symbol)
        if not st:
            return

        async with st.lock:
            if len(st.candles) < SET.vwap_window:
                self._rate_limited_no_trade(symbol, "WARMING_UP", f"candles={len(st.candles)}/{SET.vwap_window}")
                return

            mid = self._mid(st)
            if mid <= 0:
                self._rate_limited_no_trade(symbol, "NO_ORDERBOOK", "")
                return

            ft = self.compute_features(st, mid)
            if not ft:
                self._rate_limited_no_trade(symbol, "NO_FEATURES", "")
                return

            # update OB metrics using current ft for LAD
            self.update_ob_metrics(symbol, ft)

            # hard filters
            if not (SET.min_avg_range_1m_pct <= ft.avg_range_1m_pct <= SET.max_avg_range_1m_pct):
                self._rate_limited_no_trade(symbol, "FILTER_RANGE", f"avgR={ft.avg_range_1m_pct:.3f}%")
                return
            if not (SET.mean_abs_dev_min_pct <= ft.mean_abs_dev_pct <= SET.mean_abs_dev_max_pct):
                self._rate_limited_no_trade(symbol, "FILTER_MEAN_DEV", f"meanAbsDev={ft.mean_abs_dev_pct:.3f}%")
                return
            if ft.max_dev_pct > SET.max_dev_max_pct:
                self._rate_limited_no_trade(symbol, "FILTER_MAX_DEV", f"maxDev={ft.max_dev_pct:.3f}%")
                return
            if not (SET.band_width_min_pct <= ft.band_width_pct <= SET.band_width_max_pct):
                self._rate_limited_no_trade(symbol, "FILTER_BAND", f"bw={ft.band_width_pct:.3f}%")
                return
            if st.obm.spread_pct > SET.max_spread_pct:
                self._rate_limited_no_trade(symbol, "SPREAD_TOO_WIDE", f"spread={st.obm.spread_pct:.4f}%")
                return

            # impulse marker updates global regime memory
            imp = self.impulse_reason(st, ft)
            if imp:
                self.global_impulse_ts.append(ts())
                # If position is open and impulse happens, we can exit (protect).
                # Keep it simple: close on impulse.
                if st.position:
                    pos = st.position
                    self._update_mfe_mae(pos, mid)
                    exit_px = self._exit_exec_price(st, pos.side) or st.candles[-1].close
                    self._write_exit(st, pos, exit_px, imp)
                    st.position = None
                    return
                else:
                    log.info("[IMPULSE] %s %s imp30m_global=%d", symbol, imp, self._impulses_30m_global())
                    return

        # Trend gate (strict): FLAT => NO TRADE
        tr = await self.compute_trend(symbol)
        async with st.lock:
            # IMPORTANT: могло измениться состояние, пока ждали REST
            if st is not self.states.get(symbol):
                return
            if len(st.candles) < SET.vwap_window:
                return
            mid = self._mid(st)
            if mid <= 0:
                return
            ft = self.compute_features(st, mid)
            if not ft:
                return
            self.update_ob_metrics(symbol, ft)   # если LAD/OB-метрики нужны актуальные
            if not tr:
                self._rate_limited_no_trade(symbol, "NO_TREND", "")
                return
            if tr.trend == "FLAT":
                self._rate_limited_no_trade(symbol, "TREND_FLAT_NO_TRADE", f"trendDev={tr.mean_dev_signed_long_pct:.3f}%")
                return

            # Determine allowed direction by trend
            allow_buy = (tr.trend == "UP")
            allow_sell = (tr.trend == "DOWN")

            # Regime selection
            regime = "EXP" if self._is_expansion_regime() else "MEAN"

            # Manage open position
            if st.position:
                pos = st.position
                self._update_mfe_mae(pos, mid)
                last = st.candles[-1]

                # SL by candle extremes (confirm-only)
                if pos.side == "BUY":
                    stop = pos.entry_price_exec * (1.0 - SET.sl_hard_pct / 100.0)
                    if last.low <= stop:
                        exit_px = self._exit_exec_price(st, pos.side) or stop
                        self._write_exit(st, pos, exit_px, f"SL_HARD({SET.sl_hard_pct:.2f}%)")
                        st.position = None
                        return
                else:
                    stop = pos.entry_price_exec * (1.0 + SET.sl_hard_pct / 100.0)
                    if last.high >= stop:
                        exit_px = self._exit_exec_price(st, pos.side) or stop
                        self._write_exit(st, pos, exit_px, f"SL_HARD({SET.sl_hard_pct:.2f}%)")
                        st.position = None
                        return

                # timeouts
                max_hold = SET.mean_max_hold_sec if pos.regime == "MEAN" else SET.exp_max_hold_sec
                dur = ts() - pos.entry_ts
                if dur >= max_hold:
                    exit_px = self._exit_exec_price(st, pos.side) or last.close
                    self._write_exit(st, pos, exit_px, f"TIMEOUT({int(dur)}s)")
                    st.position = None
                    return

                # exits by regime
                if pos.regime == "MEAN":
                    # VWAP exit on crossing by candle extremes
                    if pos.side == "BUY" and last.high >= ft.vwap:
                        exit_px = self._exit_exec_price(st, pos.side) or ft.vwap
                        self._write_exit(st, pos, exit_px, "VWAP")
                        st.position = None
                        return
                    if pos.side == "SELL" and last.low <= ft.vwap:
                        exit_px = self._exit_exec_price(st, pos.side) or ft.vwap
                        self._write_exit(st, pos, exit_px, "VWAP")
                        st.position = None
                        return
                else:
                    # EXP: TP
                    pnl_now = (mid - pos.entry_price_exec) / pos.entry_price_exec * 100.0
                    if pos.side == "SELL":
                        pnl_now = -pnl_now
                    if pnl_now >= SET.exp_tp_pct:
                        exit_px = self._exit_exec_price(st, pos.side) or mid
                        self._write_exit(st, pos, exit_px, f"TP_EXP({SET.exp_tp_pct:.2f}%)")
                        st.position = None
                        return

                return  # keep position

        # No open position: entries
        buf = SET.entry_buffer_pct / 100.0
        lower_trig = ft.lower * (1.0 + buf)
        upper_trig = ft.upper * (1.0 - buf)

        # distance to vwap (useful for sanity)
        dist_pct = abs(mid - ft.vwap) / ft.vwap * 100.0 if ft.vwap > 0 else 0.0

        # MEAN entries
        if regime == "MEAN":
            # BUY at lower band
            if mid <= lower_trig:
                if not allow_buy:
                    self._rate_limited_no_trade(symbol, "AGAINST_TREND", "want=BUY trend=DOWN")
                    return
                if not self._confirm_buy_mean(st):
                    self._rate_limited_no_trade(symbol, "OB_NOT_CONFIRM_MEAN_BUY",
                                                f"imb10={st.obm.imb10:.2f} micro={st.obm.micro_shift_pct:.3f}% wallzB={st.obm.bid_wall_z:.1f} hl={st.obm.bid_wall_half_life_sec:.1f}s")
                    return
                await self._open_position(st, symbol, "BUY", "MEAN", ft, dist_pct)
                return

            # SELL at upper band
            if mid >= upper_trig:
                if not allow_sell:
                    self._rate_limited_no_trade(symbol, "AGAINST_TREND", "want=SELL trend=UP")
                    return
                if not self._confirm_sell_mean(st):
                    self._rate_limited_no_trade(symbol, "OB_NOT_CONFIRM_MEAN_SELL",
                                                f"imb10={st.obm.imb10:.2f} micro={st.obm.micro_shift_pct:.3f}% wallzA={st.obm.ask_wall_z:.1f} hl={st.obm.ask_wall_half_life_sec:.1f}s")
                    return
                await self._open_position(st, symbol, "SELL", "MEAN", ft, dist_pct)
                return

            self._rate_limited_no_trade(symbol, "PRICE_INSIDE_BAND", f"mid={mid:.6g} band=[{lower_trig:.6g}..{upper_trig:.6g}]")
            return

        # EXPANSION entries (breakout)
        else:
            # BUY breakout above upper_trig (trend UP only)
            if mid >= upper_trig:
                if not allow_buy:
                    self._rate_limited_no_trade(symbol, "AGAINST_TREND", "want=BUY trend=DOWN")
                    return
                if not self._confirm_buy_breakout(st, ft):
                    self._rate_limited_no_trade(symbol, "OB_NOT_CONFIRM_EXP_BUY",
                                                f"imb25={st.obm.imb25:.2f} micro={st.obm.micro_shift_pct:.3f}% askWallZ={st.obm.ask_wall_z:.1f} move3m={ft.move_3m_pct:.2f}%")
                    return
                await self._open_position(st, symbol, "BUY", "EXP", ft, dist_pct)
                return

            # SELL breakout below lower_trig (trend DOWN only)
            if mid <= lower_trig:
                if not allow_sell:
                    self._rate_limited_no_trade(symbol, "AGAINST_TREND", "want=SELL trend=UP")
                    return
                if not self._confirm_sell_breakout(st, ft):
                    self._rate_limited_no_trade(symbol, "OB_NOT_CONFIRM_EXP_SELL",
                                                f"imb25={st.obm.imb25:.2f} micro={st.obm.micro_shift_pct:.3f}% bidWallZ={st.obm.bid_wall_z:.1f} move3m={ft.move_3m_pct:.2f}%")
                    return
                await self._open_position(st, symbol, "SELL", "EXP", ft, dist_pct)
                return

            self._rate_limited_no_trade(symbol, "NO_BREAKOUT", f"mid={mid:.6g} trig=[{lower_trig:.6g}..{upper_trig:.6g}]")
            return

    async def _open_position(self, st: SymbolState, symbol: str, side: str, regime: str, ft: Features, dist_pct: float) -> None:
        entry_px = self._entry_exec_price(st, side)
        if entry_px <= 0:
            self._rate_limited_no_trade(symbol, "NO_ORDERBOOK_FOR_ENTRY", "")
            return

        pos = Position(
            trade_id=self._next_trade_id(),
            symbol=symbol,
            side=side,
            regime=regime,
            entry_ts=ts(),
            entry_price_exec=entry_px,

            entry_vwap=ft.vwap,
            entry_upper=ft.upper,
            entry_lower=ft.lower,
            entry_mean_abs_dev_pct=ft.mean_abs_dev_pct,
            entry_mean_dev_signed_pct=ft.mean_dev_signed_pct,
            entry_last_dev_signed_pct=ft.last_dev_signed_pct,
            entry_band_width_pct=ft.band_width_pct,
            entry_bw_z=ft.bw_z,
            entry_distance_pct=dist_pct,
            entry_avg_range_1m_pct=ft.avg_range_1m_pct,
            entry_move_1m_pct=ft.move_1m_pct,
            entry_move_3m_pct=ft.move_3m_pct,

            entry_spread_pct=st.obm.spread_pct,
            entry_imb10=st.obm.imb10,
            entry_imb25=st.obm.imb25,
            entry_micro_shift_pct=st.obm.micro_shift_pct,
            entry_bid_wall_z=st.obm.bid_wall_z,
            entry_ask_wall_z=st.obm.ask_wall_z,
            entry_bid_wall_decay=st.obm.bid_wall_decay,
            entry_ask_wall_decay=st.obm.ask_wall_decay,
            entry_bid_wall_half_life_sec=st.obm.bid_wall_half_life_sec,
            entry_ask_wall_half_life_sec=st.obm.ask_wall_half_life_sec,
            entry_slope_bid=st.obm.slope_bid,
            entry_slope_ask=st.obm.slope_ask,
            entry_lad_buy=st.obm.lad_buy,
            entry_lad_sell=st.obm.lad_sell,

            entry_impulses_30m_global=self._impulses_30m_global(),
        )
        st.position = pos

        log.info(
            "[ENTRY] %s %s %s entry=%.6g mid=%.6g vwap=%.6g band=[%.6g..%.6g] "
            "devAbs=%.3f%% devSigned=%.3f%% bw=%.3f%% bwz=%.2f dist=%.3f%% "
            "ob(sp=%.4f imb10=%.2f imb25=%.2f micro=%.3f%% wallzB=%.1f wallzA=%.1f hlB=%.1fs hlA=%.1fs) imp30m=%d",
            symbol, side, regime, entry_px, self._mid(st), ft.vwap, ft.lower, ft.upper,
            ft.mean_abs_dev_pct, ft.mean_dev_signed_pct, ft.band_width_pct, ft.bw_z, dist_pct,
            st.obm.spread_pct, st.obm.imb10, st.obm.imb25, st.obm.micro_shift_pct,
            st.obm.bid_wall_z, st.obm.ask_wall_z, st.obm.bid_wall_half_life_sec, st.obm.ask_wall_half_life_sec,
            pos.entry_impulses_30m_global
        )

    # ---------- warm-start + subscriptions ----------

    async def warm_start_symbol(self, symbol: str) -> bool:
        if not self.rest:
            return False
        st = self.states.setdefault(symbol, SymbolState())

        async with self.sem_kline:
            try:
                raw = await self.rest.get_kline_1m(symbol, limit=SET.warmup_klines)
            except Exception as e:
                log.warning("[WARM_FAIL] %s %s", symbol, e)
                return False

        if not raw:
            log.warning("[WARM_FAIL] %s no klines", symbol)
            return False

        rows = list(reversed(raw))
        st.candles.clear()
        st.last_closes.clear()
        st.bw_hist.clear()

        ok = 0
        for r in rows:
            if len(r) < 7:
                continue
            start = int(float(r[0]))
            o = f(r[1]); h = f(r[2]); l = f(r[3]); c = f(r[4]); v = f(r[5])
            if c <= 0:
                continue
            st.candles.append(Candle(start=start, open=o, high=h, low=l, close=c, volume=max(v, 0.0)))
            st.last_closes.append(c)
            ok += 1

        # seed bw_hist a bit for bw_z
        if len(st.candles) >= SET.vwap_window:
            candles = list(st.candles)
            for i in range(max(SET.vwap_window, 5), len(candles) + 1):
                window = candles[i-SET.vwap_window:i]
                pv = vv = 0.0
                closes = []
                for c in window:
                    typical = (c.high + c.low + c.close) / 3.0
                    pv += typical * c.volume
                    vv += c.volume
                    closes.append(c.close)
                vwap = safe_div(pv, vv, default=closes[-1] if closes else 0.0)
                if vwap <= 0 or not closes:
                    continue
                dev_abs = [abs(x - vwap) / vwap * 100.0 for x in closes]
                mean_abs = sum(dev_abs) / len(dev_abs)
                upper = vwap * (1.0 + SET.band_k * mean_abs / 100.0)
                lower = vwap * (1.0 - SET.band_k * mean_abs / 100.0)
                bw = (upper - lower) / vwap * 100.0
                st.bw_hist.append(bw)

        log.info("[WARM] %s ok=YES candles=%d/%d", symbol, len(st.candles), SET.warmup_klines)
        return len(st.candles) >= SET.vwap_window

    async def update_subscriptions(self, desired_symbols: List[str], force: bool = False) -> None:
        # keep open positions always
        locked = {s for s, st in self.states.items() if st.position is not None}
        desired = set(desired_symbols) | locked

        add = desired - self.subscribed_symbols
        rem = self.subscribed_symbols - desired

        if force:
            rem = set(self.subscribed_symbols)
            add = desired

        if not add and not rem:
            return

        # unsubscribe
        if rem:
            rem_topics = []
            for s in rem:
                rem_topics += [f"orderbook.{SET.ob_levels}.{s}", f"kline.1.{s}"]
            ok = await self._safe_send({"op": "unsubscribe", "args": rem_topics})
            if ok:
                for tpc in rem_topics:
                    self.subscribed_topics.discard(tpc)
                self.subscribed_symbols -= rem
                log.info("[SUB] -%s", sorted(list(rem)))

        # warm-start before subscribe
        for s in sorted(list(add)):
            await self.warm_start_symbol(s)

        # subscribe add
        if add:
            add_topics = []
            for s in add:
                add_topics += [f"orderbook.{SET.ob_levels}.{s}", f"kline.1.{s}"]
                self.states.setdefault(s, SymbolState())
            ok = await self._safe_send({"op": "subscribe", "args": add_topics})
            if ok:
                self.subscribed_topics |= set(add_topics)
                self.subscribed_symbols |= set(add)
                log.info("[SUB] +%s", sorted(list(add)))

    # ---------- WS loops ----------

    async def _safe_send(self, payload: dict) -> bool:
        try:
            if not self.ws:
                return False
            await self.ws.send_json(payload)
            return True
        except Exception as e:
            log.warning("[WS_SEND_FAIL] %s op=%s -> reconnect", e, payload.get("op"))
            await self._reconnect()
            return False

    async def _reconnect(self) -> None:
        async with self._reconnect_lock:
            if self._closing:
                return

            locked = {s for s, st in self.states.items() if st.position is not None}
            desired = set(self.subscribed_symbols) | locked

            try:
                if self.ws:
                    await self.ws.close()
            except Exception:
                pass

            await self._connect_ws()
            self.subscribed_topics.clear()
            self.subscribed_symbols.clear()

            if desired:
                await self.update_subscriptions(sorted(list(desired)), force=True)

    # - if async-for ends (ws closed), we log and reconnect
    async def _recv_loop(self) -> None:
        while not self._closing:
            try:
                if not self.ws:
                    await asyncio.sleep(0.2)
                    continue

                async for msg in self.ws:
                    if self._closing:
                        return
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        continue

                    self.last_msg_ts = ts()

                    try:
                        data = msg.json()
                    except Exception:
                        continue

                    topic = data.get("topic", "")
                    if not topic:
                        continue

                    # orderbook.50.SYMBOL
                    if topic.startswith(f"orderbook.{SET.ob_levels}."):
                        symbol = topic.split(".")[-1]
                        st = self.states.setdefault(symbol, SymbolState())
                        d = data.get("data") or {}
                        bids = d.get("b") or []
                        asks = d.get("a") or []

                        # store depth (Bybit provides price/size strings)
                        # we treat each update as "full enough"; good for confirmations
                        st.bids = [(float(p), float(sz)) for p, sz in bids[:SET.ob_levels] if float(sz) > 0]
                        st.asks = [(float(p), float(sz)) for p, sz in asks[:SET.ob_levels] if float(sz) > 0]
                        # ensure sorting
                        st.bids.sort(key=lambda x: x[0], reverse=True)
                        st.asks.sort(key=lambda x: x[0])

                        self._update_best_from_depth(st)

                        # update OB metrics (needs ft for LAD; if no ft yet, pass None)
                        mid = self._mid(st)
                        ft = self.compute_features(st, mid) if (mid > 0 and len(st.candles) >= SET.vwap_window) else None
                        self.update_ob_metrics(symbol, ft)

                    # kline.1.SYMBOL
                    elif topic.startswith("kline.1."):
                        symbol = topic.split(".")[-1]
                        st = self.states.setdefault(symbol, SymbolState())
                        for c in data.get("data") or []:
                            if not c.get("confirm"):
                                continue
                            start = int(c.get("start", 0))
                            if start <= 0 or start == st.last_kline_start:
                                continue
                            st.last_kline_start = start
                            candle = Candle(
                                start=start,
                                open=float(c["open"]),
                                high=float(c["high"]),
                                low=float(c["low"]),
                                close=float(c["close"]),
                                volume=float(c["volume"]),
                            )
                            st.candles.append(candle)
                            st.last_closes.append(candle.close)

                            # strategy step (async because trend uses REST)
                            self._spawn(self.on_confirm_candle(symbol), f"logic_{symbol}")


                # If we are here: WS stream ended normally (no exception)
                if not self._closing:
                    log.warning("[WS_LOOP_ENDED] stream ended without exception -> reconnect")
                    await self._reconnect()
                    await asyncio.sleep(SET.reconnect_backoff_sec)

            except Exception as e:
                log.warning("[RECV_LOOP_ERR] %s -> reconnect", e)
                await self._reconnect()
                await asyncio.sleep(SET.reconnect_backoff_sec)

    async def _ping_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(SET.ping_sec)
            try:
                if self.ws:
                    await self.ws.send_json({"op": "ping"})
            except Exception as e:
                log.warning("[PING_FAIL] %s -> reconnect", e)
                await self._reconnect()

    async def _watchdog_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(SET.watchdog_sec)
            if ts() - self.last_msg_ts > SET.ws_stale_sec:
                log.warning("[WS_STALE] no messages %.1fs -> reconnect", ts() - self.last_msg_ts)
                await self._reconnect()
                await asyncio.sleep(SET.reconnect_backoff_sec)

    # ---------- scanner loop (choose symbols) ----------

    def _passes_allow_deny(self, symbol: str) -> bool:
        if symbol in SET.denylist_symbols:
            return False
        if SET.allowlist_symbols:
            return symbol in SET.allowlist_symbols
        return True

    def _score_candidate(self, last_price: float, spread_pct: float, turnover: float, tr: TrendInfo) -> float:
        """
        Simple scoring:
        - prefer high turnover
        - penalize spread
        - penalize trend FLAT (we won't trade anyway)
        """
        if tr.trend == "FLAT":
            return -1e9
        liq = clamp(math.log10(max(1.0, turnover)) - 7.0, 0.0, 5.0) * 10.0  # ~0..50
        sp_pen = clamp(spread_pct / max(1e-9, SET.max_spread_pct), 0.0, 3.0) * 10.0
        return liq - sp_pen

    async def _scanner_loop(self) -> None:

        while not self._closing:
            t0 = ts()
            try:
                await self.scan_once_and_update()
            except Exception as e:
                log.exception("[SCAN_FAIL] %s", e)
            dt = ts() - t0
            await asyncio.sleep(max(0.2, SET.scan_interval_sec - dt))

    async def scan_once_and_update(self) -> None:
        assert self.rest is not None

        tickers = await self.rest.get_linear_tickers()
        items: List[Tuple[str, float, float, float, float]] = []
        for t in tickers:
            s = str(t.get("symbol", "")).strip()
            if not s or not s.endswith("USDT"):
                continue
            if not self._passes_allow_deny(s):
                continue

            last = f(t.get("lastPrice"))
            bid = f(t.get("bid1Price"))
            ask = f(t.get("ask1Price"))
            if last <= 0 or bid <= 0 or ask <= 0 or ask < bid:
                continue
            if last < SET.min_price_usdt:
                continue

            spread_pct = (ask - bid) / last * 100.0
            if spread_pct > SET.max_spread_pct:
                continue

            turnover = f(t.get("turnover24h"))
            if turnover < SET.min_24h_turnover_usdt:
                continue

            items.append((s, last, bid, ask, turnover))

        # top by turnover
        items.sort(key=lambda x: x[4], reverse=True)
        items = items[:SET.universe_top_by_turnover]

        # evaluate trend and score
        candidates: List[Candidate] = []

        async def eval_one(sym: str, last: float, bid: float, ask: float, turnover: float) -> Optional[Candidate]:
            tr = await self.compute_trend(sym)
            if not tr:
                return None
            spread_pct = (ask - bid) / last * 100.0
            score = self._score_candidate(last, spread_pct, turnover, tr)
            return Candidate(symbol=sym, score=score, last_price=last, spread_pct=spread_pct, turnover=turnover, trend=tr)

        results = await asyncio.gather(*[eval_one(*it) for it in items], return_exceptions=True)
        for r in results:
            if isinstance(r, Candidate):
                candidates.append(r)

        candidates.sort(key=lambda c: c.score, reverse=True)
        top = candidates[:max(5, min(15, len(candidates)))]  # keep a small rotation pool

        # hold (anti-flap)
        t = ts()
        for c in top:
            st = self.states.setdefault(c.symbol, SymbolState())
            st.top_hold_until_ts = max(st.top_hold_until_ts, t + SET.top_hold_min_sec)

        desired = [s for s, st in self.states.items() if st.top_hold_until_ts > t]
        # cap desired
        if len(desired) > SET.desired_cap:
            desired.sort(key=lambda sym: self.states[sym].top_hold_until_ts, reverse=True)
            desired = desired[:SET.desired_cap]

        await self.update_subscriptions(desired)

        # Export scanner output for "human mode" (so you can open it in tmux/VPS
        # and see what the bot currently watches). Atomic replace to avoid partial files.
        try:
            out = {
                "ts": int(t),
                "expansion_regime": self._is_expansion_regime(),
                "impulses_30m_global": self._impulses_30m_global(),
                "desired": desired,
                "candidates": [
                    {
                        "symbol": c.symbol,
                        "score": round(c.score, 4),
                        "trend": c.trend.trend,
                        "trend_dev_signed_long_pct": round(c.trend.mean_dev_signed_long_pct, 6),
                        "last_price": c.last_price,
                        "spread_pct": round(c.spread_pct, 6),
                        "turnover24h_usdt": c.turnover,
                    }
                    for c in candidates[: max(SET.desired_cap, 30)]
                ],
            }
            tmp = SET.top_json_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f_out:
                json.dump(out, f_out, ensure_ascii=False, indent=2)
            os.replace(tmp, SET.top_json_file)
        except Exception as e:
            log.warning("[TOP_JSON_FAIL] %s", e)

        top_str = ", ".join([f"{c.symbol}:{c.score:.1f}({c.trend.trend})" for c in candidates[:SET.desired_cap]]) if candidates else "NONE"
        log.info("[SCAN] pool=%d cand=%d desired=%d top=%s expReg=%s imp30m=%d",
                 len(items), len(candidates), len(desired), top_str,
                 "YES" if self._is_expansion_regime() else "NO", self._impulses_30m_global())


# =========================
# Main
# =========================
async def main() -> None:
    setup_logging()
    bot = UnifiedVWAPOB50Bot()
    await bot.start()

    stop_ev = asyncio.Event()

    def _request_stop() -> None:
        if not stop_ev.is_set():
            log.info("[STOP] signal received -> shutting down")
            stop_ev.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except NotImplementedError:
            # Windows / some environments
            signal.signal(sig, lambda *_: _request_stop())

    await stop_ev.wait()
    await bot.stop()


if __name__ == "__main__":
    asyncio.run(main())
