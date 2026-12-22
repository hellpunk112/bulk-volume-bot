import asyncio
import json
import math
import random
import time
import uuid
from collections import deque
from datetime import datetime, timezone

from .bulk import apply_l2_delta, levels, microprice, mid
from .config import STATE_FILE, load_config, save_config

INDEX_ASSETS = set('SPX SP500 SPY NDX NASDAQ NASDAQ100 QQQ DJI DOW RUSSELL RUT RTY XYZ100 US500 US100 US30 US2000 NAS100 DE30 DE40 UK100 FTSE JP225 NI225 NIKKEI HSI KOSPI KOSPI200 EU50 SX5E FRA40 ES35 IBEX AEX SMI'.split())
RWA_ASSETS = set('AAPL NVDA TSLA META GOOGL GOOG AVGO INTC MU MSTR MSFT AMZN AMD NFLX CRM ORCL PLTR COIN HOOD BABA NIO LI XPEV RIVN LCID GM JPM GS MA PYPL SQ SHOP UBER ABNB DIS WMT COST NKE SNDK WDC STX ANET PANW CRWD SNOW DDOG NET MDB TEAM OKTA ZS IONQ RGTI QBTS PATH SOFI MARA RIOT CLSK HUT CRCL URI UNITREE SKHYNIX SKHX ASML TSM LRCX KLAC AMAT MRVL TXN QCOM COHR LITE DELL HPE HPQ IBM CSCO GLW VRT LLY PFE JNJ UNH XOM CVX SLB HAL OXY COP DVN FANG VLO MPC PSX WMB KMI ET EPD OKE TRP ENB MPLX PAA WDS BK BLK SCHW MS BAC WFC C AXP USB PNC TFC COF ALL TRV PGR CB AIG MET PRU AFL CME ICE NDAQ CBOE MSCI SPGI MCO FIS GPN ADP INTU CDNS SNPS ANSS FTNT SMH SOXX XLE XLF XLK XBI ARKK TLT GLD SLV USO UNG BITO KRE XOP XHB ITB FBT FXI EWZ EEM VWO AGG HYG LQD SHY IEF BIL SGOV GDX GDXJ URA URNM TAN REMX GOLD SILVER WTI OIL BRENT COPPER PLATINUM PALLADIUM NATGAS NG CORN WHEAT SOYBEANS COCOA SUGAR COFFEE COTTON ALUMINUM ZINC NICKEL XAUUSD XAGUSD EURUSD GBPUSD USDJPY USDCHF AUDUSD USDCAD NZDUSD EURJPY GBPJPY AUDJPY EURGBP USDSEK USDNOK DXY'.split())
# Venue-specific stock/ETF/commodity markets that are not crypto assets.
RWA_ASSETS.update('ANT SOXL SPACEX PAXG'.split())
COMMODITY_FX_ASSETS = set('PAXG GOLD SILVER XAUUSD XAGUSD WTI OIL BRENT NGAS NG NATGAS COPPER PLATINUM PALLADIUM CORN WHEAT SOYBEANS COCOA SUGAR COFFEE COTTON ALUMINUM ZINC NICKEL EURUSD GBPUSD USDJPY USDCHF AUDUSD USDCAD NZDUSD EURJPY GBPJPY AUDJPY EURGBP USDSEK USDNOK DXY'.split())


def asset_class(symbol):
    base = str(symbol or '').upper().split('-')[0]
    if base in INDEX_ASSETS:
        return 'index'
    if base in RWA_ASSETS:
        return 'rwa'
    return 'crypto'


def is_tradfi(symbol):
    """BULK's reduced-fee traditional-market group: stocks, ETFs and indexes."""
    base = str(symbol or '').upper().split('-')[0]
    return base in INDEX_ASSETS or (base in RWA_ASSETS and base not in COMMODITY_FX_ASSETS)


def market_group(symbol):
    if asset_class(symbol) == 'crypto':
        return 'crypto'
    if is_tradfi(symbol):
        return 'tradfi'
    return 'other'


def spread_pair_group(long_symbol, short_symbol):
    groups = {market_group(long_symbol), market_group(short_symbol)}
    if groups == {'crypto'}:
        return 'crypto'
    if 'tradfi' in groups:
        return 'tradfi'
    return 'other'


def now_ms():
    return int(time.time() * 1000)


def day_key(ts=None):
    return datetime.fromtimestamp((ts or now_ms()) / 1000, timezone.utc).strftime('%Y-%m-%d')


def money(x):
    return round(float(x or 0), 8)


class PaperEngine:
    def __init__(self):
        self.config = load_config()
        self.state = self._load_state()
        self.normalize_oneway_lots()
        self.markets = {}
        self.selected = list(self.config.get('symbols') or [])
        self.scan_rows = []
        self.ws_connected = False
        self.last_scan = 0
        self.scan_ready = False
        self.last_save = 0
        self.last_eval = 0
        self.last_error = None
        self._dirty = False
        self._lock = asyncio.Lock()
        self.wallet_store = None
        self.live_trader = None
        self.wallet_status = None
        self.news_guard = None
        self._live_account_cache = {'at': 0, 'data': None}

    def _fresh_state(self):
        eq = float(self.config.get('paperEquityUsd', 1000))
        return {
            'version': 1,
            'startedAt': now_ms(),
            'startingEquityUsd': eq,
            'realizedNetUsd': 0.0,
            'volumeTotalUsd': 0.0,
            'volumeMakerUsd': 0.0,
            'volumeTakerUsd': 0.0,
            'feesUsd': 0.0,
            'fundingUsd': 0.0,
            'dayKey': day_key(),
            'dayVolumeUsd': 0.0,
            'dayStartEquityUsd': eq,
            'peakEquityUsd': eq,
            'lots': [],
            'pairs': [],
            'closedPairs': [],
            'fills': [],
            'logs': [],
            'quotes': {},
            'pace': {'lotId': None, 'lastClose': 0, 'nextSide': 1},
            'live': {'pace': {'phase': 'idle'}, 'leverageSet': {}, 'lastError': None, 'liveVolumeUsd': 0.0, 'liveMakerVolumeUsd': 0.0, 'liveTakerVolumeUsd': 0.0, 'liveFeesUsd': 0.0, 'liveDayKey': day_key(), 'liveDayVolumeUsd': 0.0},
            'liveRisk': {'dayKey': None, 'dayStartEquityUsd': None, 'peakEquityUsd': None},
            'halted': False,
            'paused': False,
            'killSwitch': False,
            'riskReason': None,
            'roundTripTimes': [],
            'executionErrors': 0,
            'strategyStats': {},
            'markoutPending': [],
            'markoutRecent': [],
            'symbolCooldowns': {},
        }

    def _load_state(self):
        try:
            if STATE_FILE.exists():
                st = json.loads(STATE_FILE.read_text())
                if isinstance(st, dict) and st.get('version') == 1:
                    base = self._fresh_state()
                    base.update(st)
                    return base
        except Exception:
            pass
        return self._fresh_state()

    def normalize_oneway_lots(self):
        """Merge legacy fragmented same-direction lots into one-way net lots."""
        merged = []
        idx = {}
        for lot in list(self.state.get('lots', [])):
            try:
                key = (lot.get('symbol'), lot.get('strategy'), int(lot.get('side') or 0), lot.get('pairId') or None)
                qty = float(lot.get('qty') or 0)
                if qty <= 0 or not key[0]:
                    continue
                if key not in idx:
                    row = dict(lot)
                    row['qty'] = qty
                    idx[key] = row
                    merged.append(row)
                    continue
                row = idx[key]
                old = float(row.get('qty') or 0)
                row['entry'] = (old * float(row.get('entry') or 0) + qty * float(lot.get('entry') or 0)) / (old + qty)
                row['qty'] = old + qty
                row['funding'] = float(row.get('funding') or 0) + float(lot.get('funding') or 0)
                row['time'] = min(int(row.get('time') or now_ms()), int(lot.get('time') or now_ms()))
            except Exception:
                merged.append(lot)
        self.state['lots'] = merged

    def save(self, force=False):
        if not force and not self._dirty:
            return
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix('.tmp')
        tmp.write_text(json.dumps(self.state, separators=(',', ':')))
        tmp.replace(STATE_FILE)
        self._dirty = False
        self.last_save = time.time()

    def mark_dirty(self):
        self._dirty = True

    def log(self, level, msg):
        row = {'t': now_ms(), 'level': level, 'msg': str(msg)[:500]}
        self.state.setdefault('logs', []).append(row)
        self.state['logs'] = self.state['logs'][-180:]
        self.mark_dirty()

    def market(self, symbol):
        return self.markets.setdefault(symbol, {
            'symbol': symbol,
            'ticker': None,
            'book': None,
            'trades': deque(maxlen=500),
            'prices': deque(maxlen=600),
            'quote': None,
            'meta': {},
        })

    def update_config(self, patch):
        from .config import clean_patch
        cp = clean_patch(patch)
        if not cp:
            return False
        self.config.update(cp)
        save_config(self.config)
        if 'liveCryptoPairs' in cp or 'liveStockPairs' in cp:
            self.last_scan = 0
        if 'paperEquityUsd' in cp and not self.state.get('lots'):
            # A fresh flat paper account may be resized safely.
            self.state['startingEquityUsd'] = float(cp['paperEquityUsd'])
        self.log('info', 'Settings updated: ' + ', '.join(sorted(cp)))
        return True

    def scan_metrics(self, symbol, volume24, ticker=None):
        """Explainable smart-market ranking using only public market data.

        Liquidity is proxied by 24h quote volume plus open-interest notional.
        Order-book spread/depth/imbalance are included when the websocket book is
        already available; first scans still rank all eligible markets from ticker,
        funding and volatility data instead of skipping them.
        """
        t = ticker or {}
        cls = asset_class(symbol)
        mark = float(t.get('markPrice') or t.get('lastPrice') or self.mark(symbol) or 0)
        volume24 = float(volume24 or t.get('quoteVolume') or 0)
        oi_notional = float(t.get('openInterest') or 0) * mark if mark else 0.0
        try:
            vscore = min(math.log10(max(0.0, volume24) + 1.0), 8.0) * 12.0
            lscore = min(math.log10(max(0.0, oi_notional) + 1.0), 8.0) * 3.0
        except Exception:
            vscore = lscore = 0.0
        tradfi = is_tradfi(symbol)
        score = vscore + lscore + (10.0 if cls == 'crypto' else 0.0)
        if tradfi and self.config.get('liveSpreadPreferTradFi', True):
            # TradFi taker fees are materially lower during BULK Growth Mode and the
            # best stock/ETF pairs are often tightly correlated. This is a preference,
            # not a hard exclusion of better crypto opportunities.
            score += float(self.config.get('liveSpreadTradFiScanBonus', 6.0))
        reasons = []
        if cls != 'crypto' and not tradfi:
            score -= 1000.0
            reasons.append('unsupported non-crypto market filtered')
        elif cls != 'crypto' and self.config.get('autoSelectCryptoOnly', True) and not self.config.get('liveSpreadUseTradFi', True):
            score -= 1000.0
            reasons.append('non-crypto market filtered')
        min_volume = float(self.config.get('scannerMinVolume24hUsd', 25000) or 0)
        if volume24 < min_volume:
            score -= 90.0
            reasons.append('illiquid: low 24h volume')
        meta = self.market(symbol).get('meta') or {}
        atr = float(meta.get('atrPct') or 0)
        hi = float(t.get('highPrice') or 0)
        lo = float(t.get('lowPrice') or 0)
        day_range_pct = (hi - lo) / mark * 100 if hi > lo > 0 and mark else 0.0
        regime_vol = float(t.get('regimeVol') or t.get('fairVol') or 0)
        max_regime = float(self.config.get('scannerMaxRegimeVol', 35) or 0)
        if atr:
            if atr > 1.5:
                score -= (atr - 1.5) * 10.0
                reasons.append('high ATR')
            elif atr < 0.15:
                score -= 4.0
        elif day_range_pct > 8.0:
            score -= (day_range_pct - 8.0) * 1.5
            reasons.append('wide daily range')
        if max_regime and regime_vol > max_regime:
            score -= min(80.0, (regime_vol - max_regime) * 3.0)
            reasons.append('high regime volatility')
        funding_apr = float(t.get('fundingRate') or 0) * 8760 * 100
        if abs(funding_apr) > 80:
            score -= min(25.0, (abs(funding_apr) - 80) / 8.0)
            reasons.append('extreme funding/crowding')
        bid, ask = self.best(symbol)
        spread_bps = depth_usd = 0.0
        imbalance = 0.0
        if bid and ask and bid[0] > 0 and ask[0] > bid[0]:
            fair = (bid[0] + ask[0]) / 2
            spread_bps = (ask[0] - bid[0]) / fair * 10000
            book = self.market(symbol).get('book')
            bids, asks = levels(book) if book else ([], [])
            depth_usd = sum(p * q for p, q in bids[:5]) + sum(p * q for p, q in asks[:5])
            imbalance = self.imbalance(symbol)
            if spread_bps < 1.0:
                score -= 5.0
                reasons.append('spread too tight/toxic')
            elif spread_bps > 35.0:
                score -= 8.0
                reasons.append('spread too wide/illiquid')
            else:
                score += min(spread_bps, 15.0) * 0.35
            if depth_usd and depth_usd < 1500:
                score -= 18.0
                reasons.append('thin visible book depth')
        adverse = self.mm_adverse_bps(symbol)
        score -= adverse * 1.5
        until = float(self.state.get('symbolCooldowns', {}).get(symbol, 0) or 0)
        if until > time.time():
            score -= 100.0
            reasons.append('toxic-fill cooldown')
        eligible = not reasons or all(x not in ('non-crypto market filtered', 'unsupported non-crypto market filtered', 'illiquid: low 24h volume') for x in reasons)
        if max_regime and regime_vol > max_regime * 1.5:
            eligible = False
        return {
            'symbol': symbol, 'score': round(score, 2), 'eligible': bool(eligible),
            'class': cls, 'group': market_group(symbol), 'volume24hUsd': volume24, 'openInterestUsd': oi_notional,
            'fundingApr': funding_apr, 'atrPct': atr, 'dayRangePct': day_range_pct,
            'regimeVol': regime_vol, 'spreadBps': spread_bps, 'depth5Usd': depth_usd,
            'imbalance': imbalance, 'adverseBps': adverse, 'reasons': reasons,
        }

    def selection_score(self, symbol, volume24, ticker=None):
        return float(self.scan_metrics(symbol, volume24, ticker).get('score') or 0)

    async def scan(self, api, force=False):
        if not force and time.time() - self.last_scan < float(self.config.get('scanIntervalSec', 600)):
            return
        self.last_scan = time.time()
        try:
            rows = await api.markets()
            bysym = {m['symbol']: m for m in rows}
            tickers = []
            raw_candidates = [s for s in bysym if s.endswith('-USD')]
            crypto_candidates = [s for s in raw_candidates if asset_class(s) == 'crypto']
            tradfi_candidates = [s for s in raw_candidates if is_tradfi(s)]
            if self.config.get('liveSpreadUseTradFi', True):
                # Mixed universe: crypto plus reduced-fee stock/ETF/index markets. Commodity,
                # FX and other non-equity RWA markets stay outside the spread-pair scanner.
                candidates = list(dict.fromkeys(crypto_candidates + tradfi_candidates))
            else:
                candidates = crypto_candidates if self.config.get('autoSelectCryptoOnly', True) and len(crypto_candidates) >= int(self.config.get('maxSymbols', 3)) else raw_candidates
            # The live engine can only trade explicitly configured spread pairs.
            # Restricting the expensive scan universe to those markets avoids a long
            # startup scan and unnecessary BULK rate-limit pressure.
            scan_pair_focus = set()
            if self.config.get('liveMmEnabled'):
                for pd in self.configured_spread_pairs():
                    scan_pair_focus.update((pd.get('a'), pd.get('b')))
            if scan_pair_focus:
                candidates = [s for s in candidates if s in scan_pair_focus]
            # Keep the scan deliberately slow: BULK's nginx rate-limits short bursts.
            for s in candidates[:35]:
                try:
                    t = await api.ticker(s)
                    tickers.append((s, float(t.get('quoteVolume') or 0), t))
                except Exception:
                    oldt = self.market(s).get('ticker') or {}
                    if float(oldt.get('quoteVolume') or 0) > 0:
                        tickers.append((s, float(oldt.get('quoteVolume') or 0), oldt))
                    continue
            tickers.sort(key=lambda x: x[1], reverse=True)
            # Hydrate real order books for the most liquid scan candidates so spread,
            # visible depth and imbalance are part of the first ranking rather than
            # only appearing after websocket subscription. Existing websocket books
            # are left untouched to preserve delta sequencing.
            book_limit = min(len(tickers), max(12, int(self.config.get('maxSymbols', 5)) + 6))
            for s, _, _ in tickers[:book_limit]:
                if self.market(s).get('book'):
                    continue
                try:
                    snap = await api.l2book(s)
                    if snap and (snap.get('levels') or [[], []])[0]:
                        self.market(s)['book'] = snap
                except Exception:
                    pass
            scan_rows = [self.scan_metrics(s, v, t) for s, v, t in tickers if v > 0]
            scan_rows.sort(key=lambda x: x.get('score') or 0, reverse=True)
            for i, row in enumerate(scan_rows, 1):
                row['rank'] = i
                row['selected'] = False
            self.scan_rows = scan_rows
            score_by_symbol = {x.get('symbol'): float(x.get('score') or 0) for x in scan_rows}
            eligible_by_symbol = {x.get('symbol'): bool(x.get('eligible')) for x in scan_rows}
            if self.config.get('autoSelect'):
                n = int(self.config.get('maxSymbols', 5))
                pair_focus_symbols = set()
                if self.config.get('liveMmEnabled'):
                    for pd in self.configured_spread_pairs():
                        pair_focus_symbols.update((pd.get('a'), pd.get('b')))
                ranked = sorted(((score_by_symbol.get(s, -9999.0), s, v) for s, v, t in tickers if v > 0), reverse=True)
                manual = []
                for s in self.config.get('symbols') or []:
                    if s in bysym and s not in manual and (not self.config.get('autoSelectCryptoOnly', True) or asset_class(s) == 'crypto' or (self.config.get('liveSpreadUseTradFi', True) and is_tradfi(s))):
                        manual.append(s)
                extras = []
                for score, s, v in ranked:
                    if score <= -500 or s in manual or s in extras or not eligible_by_symbol.get(s, True):
                        continue
                    # The live engine only trades explicitly configured spread pairs.
                    # Do not spend websocket/REST capacity hydrating unrelated high-score
                    # markets such as ANT/SPACEX/SOXL when they cannot be traded anyway.
                    if pair_focus_symbols and s not in pair_focus_symbols:
                        continue
                    extras.append(s)
                    if len(manual) + len(extras) >= n:
                        break
                self.selected = (manual + extras)[:n] or [s for s, v, t in tickers[:n] if v > 0] or list(self.config.get('symbols') or [])
                chosen = set(self.selected)
                for row in self.scan_rows:
                    row['selected'] = row.get('symbol') in chosen
            else:
                self.selected = [s for s in self.config.get('symbols', []) if s in bysym]
                chosen = set(self.selected)
                for row in self.scan_rows:
                    row['selected'] = row.get('symbol') in chosen
            # Explicit spread-pair markets must always have books, klines and websocket
            # data even when the scanner would rank other markets higher. This is what
            # makes user-added pairs work without code changes.
            for pair_def in self.configured_spread_pairs():
                for pair_symbol in (pair_def['a'], pair_def['b']):
                    if pair_symbol in bysym and pair_symbol not in self.selected:
                        self.selected.append(pair_symbol)
            chosen = set(self.selected)
            for row in self.scan_rows:
                row['selected'] = row.get('symbol') in chosen
            keep = set()
            spread = (self.state.get('live') or {}).get('spread') or {}
            for pair in spread.get('pairs') or []:
                keep.update(x for x in (pair.get('long'), pair.get('short'), pair.get('first')) if x)
            if spread.get('long') and spread.get('short'):
                keep.update([spread.get('long'), spread.get('short')])
            for s in sorted(keep):
                if s in bysym and s not in self.selected:
                    self.selected.append(s)
            for s in self.selected:
                mk = self.market(s)
                # Preserve previously hydrated kline/ATR/price-action fields. A
                # transient kline failure must not oscillate catastrophe stops between
                # ATR-based and fallback percentages on every scan.
                mk['meta'] = {**(mk.get('meta') or {}), **(bysym.get(s, {}) or {})}
                try:
                    rows = await api.klines(s, '1h', int((time.time() - 30 * 24 * 3600) * 1000))
                    closes = []
                    for r in rows or []:
                        try:
                            c = float(r.get('c') or 0)
                            if c > 0:
                                closes.append(c)
                        except Exception:
                            pass
                    mk['meta']['closes1h'] = closes[-760:]
                    if getattr(self, 'audit_candidate_scoring', False):
                        # Closed hourly observations only, fail closed if timestamps absent.
                        bars = {}
                        for r in rows or []:
                            try:
                                raw_t = next(r[k] for k in ('t','openTime','timestamp','time') if k in r)
                                ts = int(raw_t)
                                if ts < 10**11:
                                    ts *= 1000
                                c = float(r['c'])
                                if ts % 3600000 == 0 and ts + 3600000 <= now_ms() and math.isfinite(c) and c > 0:
                                    bars[ts] = c
                            except (StopIteration, ValueError, TypeError, KeyError, OverflowError):
                                continue
                        mk['meta']['auditHourlyBars'] = dict(sorted(bars.items())[-760:])
                        mk['meta']['closes1h'] = list(mk['meta']['auditHourlyBars'].values())

                    atr = self.atr_pct(rows)
                    if atr:
                        mk['meta']['atrPct'] = atr
                    price_action = {
                        'ret1hPct': self.kline_return_pct(rows, 1),
                        'ret4hPct': self.kline_return_pct(rows, 4),
                        'ret24hPct': self.kline_return_pct(rows, 24),
                    }
                    try:
                        rows15 = await api.klines(s, '15m', int((time.time() - 3 * 3600) * 1000))
                        price_action['ret15mPct'] = self.kline_return_pct(rows15, 1)
                    except Exception:
                        price_action['ret15mPct'] = 0.0
                    if getattr(self, 'cost_first_research', False):
                        try:
                            raw = await api.klines(s, '5m', int((time.time() - 3 * 86400) * 1000))
                            bars = {}
                            for r in raw or []:
                                try:
                                    ts = int(next(r[k] for k in ('t','openTime','timestamp','time') if k in r))
                                    if ts < 10**11:
                                        ts *= 1000
                                    c = float(r['c'])
                                    if ts % 300000 == 0 and ts + 300000 <= now_ms() and math.isfinite(c) and c > 0:
                                        bars[ts] = c
                                except (StopIteration, ValueError, TypeError, KeyError, OverflowError):
                                    continue
                            mk['meta']['auditFastBars'] = dict(sorted(bars.items())[-720:])
                        except Exception:
                            pass
                    mk['meta']['priceAction'] = price_action
                except Exception:
                    pass
            for s, v, t in tickers:
                self.update_ticker(s, t)
                self.market(s)['meta'] = {**(self.market(s).get('meta') or {}), **(bysym.get(s) or {})}
            self.last_error = None
            self.scan_ready = True
            self.log('info', 'Market scan complete; selected ' + ', '.join(self.selected))
        except Exception as e:
            self.last_error = str(e)
            self.log('error', 'Market scan failed: ' + self.last_error)

    def update_ticker(self, symbol, ticker):
        mk = self.market(symbol)
        mk['ticker'] = ticker
        px = float(ticker.get('markPrice') or ticker.get('lastPrice') or 0)
        if px > 0:
            mk['prices'].append((time.time(), px))

    async def handle_ws(self, typ, data):
        async with self._lock:
            try:
                if typ == 'ticker':
                    t = data.get('ticker') or data.get('data') or data
                    s = t.get('symbol')
                    if s:
                        self.update_ticker(s, t)
                elif typ in ('l2Snapshot', 'l2Delta'):
                    book = data.get('book') or data
                    s = book.get('symbol')
                    if s:
                        self.market(s)['book'] = apply_l2_delta(self.market(s).get('book'), book)
                        self.market(s).update(bookAt=time.time(), source='ws')
                        self.refresh_quote(s)
                elif typ == 'trades':
                    for tr in (data.get('trades') or []):
                        s = tr.get('s') or tr.get('symbol')
                        if not s:
                            continue
                        row = {'px': float(tr.get('px') or 0), 'sz': float(tr.get('sz') or 0), 'side': tr.get('side'), 'time': tr.get('time') or now_ms()}
                        if getattr(self, 'cost_first_research', False) and not tr.get('time'):
                            row['time'] = 0
                        if row['px'] > 0 and row['sz'] > 0:
                            self.market(s)['trades'].append(row)
                            self.check_maker_fill(s, row)
            except Exception as e:
                self.last_error = str(e)

    def mark(self, symbol):
        mk = self.market(symbol)
        if mk.get('book'):
            p = mid(mk['book'])
            if p:
                return p
        t = mk.get('ticker') or {}
        return float(t.get('markPrice') or t.get('lastPrice') or 0) or None

    def best(self, symbol):
        book = self.market(symbol).get('book')
        if not book:
            return None, None
        bids, asks = levels(book)
        return (bids[0] if bids else None, asks[0] if asks else None)

    def funding_ann(self, symbol):
        t = self.market(symbol).get('ticker') or {}
        try:
            return float(t.get('fundingRate') or 0) * 8760 * 100
        except Exception:
            return 0.0

    def taker_fee_bps(self, symbol):
        if is_tradfi(symbol):
            return float(self.config.get('tradFiTakerFeeBps', 1.5))
        return float(self.config.get('takerFeeBps', 3.5))

    @staticmethod
    def returns_from_closes(closes):
        out = []
        vals = []
        for x in closes or []:
            try:
                v = float(x)
                if v > 0:
                    vals.append(v)
            except Exception:
                pass
        for i in range(1, len(vals)):
            out.append(math.log(vals[i] / vals[i - 1]))
        return out

    def pair_correlation(self, a, b):
        ra = self.returns_from_closes((self.market(a).get('meta') or {}).get('closes1h'))
        rb = self.returns_from_closes((self.market(b).get('meta') or {}).get('closes1h'))
        n = min(len(ra), len(rb))
        if n < 18:
            # Scan data can be temporarily incomplete after restart. Do not block all
            # trading in that case, but do not give unknown cross-asset pairs the same
            # benefit of the doubt as same-group markets.
            return 0.60 if market_group(a) == market_group(b) else 0.30
        ra = ra[-n:]
        rb = rb[-n:]
        ma = sum(ra) / n
        mb = sum(rb) / n
        va = sum((x - ma) ** 2 for x in ra)
        vb = sum((x - mb) ** 2 for x in rb)
        if va <= 0 or vb <= 0:
            return 0.0
        return sum((x - ma) * (y - mb) for x, y in zip(ra, rb)) / math.sqrt(va * vb)

    def pair_spread_vol_bps(self, a, b):
        """Approximate one-hour volatility of the relative spread in basis points."""
        ra = self.returns_from_closes((self.market(a).get('meta') or {}).get('closes1h'))
        rb = self.returns_from_closes((self.market(b).get('meta') or {}).get('closes1h'))
        n = min(len(ra), len(rb))
        if n >= 10:
            diffs = [x - y for x, y in zip(ra[-n:], rb[-n:])]
            mean = sum(diffs) / n
            var = sum((x - mean) ** 2 for x in diffs) / max(1, n - 1)
            vol = math.sqrt(max(0.0, var)) * 10000.0
            if vol > 0:
                return vol
        atr_vals = []
        for symbol in (a, b):
            atr = float((self.market(symbol).get('meta') or {}).get('atrPct') or 0)
            if atr > 0:
                atr_vals.append(atr * 100.0)
        if atr_vals:
            return max(8.0, sum(atr_vals) / len(atr_vals))
        # Volume-first fallback when a newly added custom pair has little candle history:
        # crypto spreads are usually noisier than stock/index spreads. The cost gate still
        # blocks trades if configured fees/slippage exceed this typical movement.
        return 35.0 if market_group(a) == 'crypto' else 20.0

    def spread_volume_mode(self):
        return str(self.config.get('liveSpreadMode', 'current') or 'current').strip().lower() == 'volume'

    def live_spread_z_entry(self):
        z_entry = max(1.0, float(self.config.get('liveSpreadZScoreEntry', 1.2) or 1.2))
        # Volume mode may enter slightly earlier, but never below 1σ: structural,
        # beta, liquidity and residual-exposure hard gates remain unchanged.
        return z_entry * (0.85 if self.spread_volume_mode() else 1.0)

    def live_spread_calm_cooldown_minutes(self):
        minutes = float(self.config.get('liveSpreadVolCooldownMin', 20) or 20)
        return max(5.0, minutes * (0.50 if self.spread_volume_mode() else 1.0))

    def pair_spread_metrics(self, a, b):
        """Long-window beta-adjusted spread diagnostics.

        The main relationship is ln(A) - beta * ln(B), estimated from up to 30
        days of hourly closes. Live z-scores use the most recent 72 hours so the
        entry location can adapt, while beta stability, structural breaks and
        conditional forward outcomes use the longer window. Conditional outcomes
        answer the important question directly: after similar historical z-score
        or trend states, did the spread actually revert or continue?
        """
        ca = [float(x) for x in ((self.market(a).get('meta') or {}).get('closes1h') or []) if float(x) > 0]
        cb = [float(x) for x in ((self.market(b).get('meta') or {}).get('closes1h') or []) if float(x) > 0]
        n = min(len(ca), len(cb), 720)
        fallback = {
            'zscore': 0.0, 'rawSpreadZscore': 0.0, 'driftZ': 0.0, 'shortDriftZ': 0.0, 'meanReversion': 0.15,
            'volRatio': 1.0, 'volExpansion': 1.0, 'spreadVolBps': self.pair_spread_vol_bps(a, b),
            'beta': 1.0, 'returnBeta': 1.0, 'betaChange': 1.0, 'betaStable': False,
            'betaZscore': 0.0, 'betaSpreadVolBps': self.pair_spread_vol_bps(a, b), 'spreadSd': 0.0,
            'structuralBreak': False, 'structuralBreakZ': 0.0, 'segmentShiftZ': 0.0,
            'conditionalReversionSamples': 0, 'conditionalReversionMeanZ': 0.0, 'conditionalReversionWinRate': 0.0,
            'conditionalReversionConservativeZ': 0.0, 'conditionalContinuationSamples': 0,
            'conditionalContinuationMeanZ': 0.0, 'conditionalContinuationWinRate': 0.0,
            'conditionalContinuationConservativeZ': 0.0,
            'enoughData': False, 'longEnoughData': False, 'stability': 0.0, 'samples': 0,
        }
        if n < 24:
            return fallback
        ca, cb = ca[-n:], cb[-n:]
        try:
            la = [math.log(x) for x in ca]
            lb = [math.log(x) for x in cb]
            raw_spread_full = [x - y for x, y in zip(la, lb)]
        except Exception:
            return fallback
        n = len(la)
        if n < 24:
            return fallback

        def stdev(rows):
            rows = list(rows or [])
            if len(rows) < 2:
                return 0.0
            m = sum(rows) / len(rows)
            return math.sqrt(sum((v - m) ** 2 for v in rows) / max(1, len(rows) - 1))

        def regression_beta(xs, ys):
            if len(xs) < 8 or len(ys) != len(xs):
                return 1.0
            mx = sum(xs) / len(xs)
            my = sum(ys) / len(ys)
            vx = sum((x - mx) ** 2 for x in xs)
            if vx <= 1e-14:
                return 1.0
            return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / vx

        # Rolling regression beta. The current hedge ratio is estimated from the
        # trailing seven days; stability is tested against the earliest seven-day
        # window in the 30d sample. The spread itself uses the current fixed beta,
        # which matches what the bot can actually trade now. Varying beta inside
        # the historical spread would create large artificial moves simply because
        # the hedge ratio changed, so beta instability is handled as a gate rather
        # than being hidden inside the spread series.
        beta_window = min(168, n)
        beta = regression_beta(lb[-beta_window:], la[-beta_window:])
        initial_beta = regression_beta(lb[:beta_window], la[:beta_window])
        if not math.isfinite(beta):
            beta = 1.0
        if not math.isfinite(initial_beta):
            initial_beta = beta
        spread_full = [y - beta * x for x, y in zip(lb, la)]

        # Current entry location is measured against the recent 72h equilibrium.
        # The longer 30d sample is reserved for validation rather than being used
        # as one rigid, potentially stale mean.
        eval_n = min(72, n)
        spread = spread_full[-eval_n:]
        raw_spread = raw_spread_full[-eval_n:]
        mean = sum(spread) / eval_n
        sd = stdev(spread)
        if sd <= 1e-12:
            return fallback
        zscore = (spread[-1] - mean) / sd
        raw_mean = sum(raw_spread) / eval_n
        raw_sd = stdev(raw_spread)
        raw_z = (raw_spread[-1] - raw_mean) / raw_sd if raw_sd > 1e-12 else zscore

        dev = [x - mean for x in spread]
        x = dev[:-1]
        y = dev[1:]
        mx = sum(x) / len(x)
        my = sum(y) / len(y)
        vx = sum((v - mx) ** 2 for v in x)
        phi = 1.0
        if vx > 1e-14:
            phi = sum((u - mx) * (v - my) for u, v in zip(x, y)) / vx
        mean_reversion = max(0.0, min(1.0, 1.0 - phi))
        look = min(24 if eval_n >= 48 else 12, eval_n - 1)
        drift_z = (spread[-1] - spread[-1 - look]) / sd if look > 0 else 0.0
        short_look = min(8, eval_n - 1)
        short_drift_z = (spread[-1] - spread[-1 - short_look]) / sd if short_look > 0 else drift_z

        ra = self.returns_from_closes(ca)
        rb = self.returns_from_closes(cb)
        va, vb = stdev(ra), stdev(rb)
        vol_ratio = max(va, vb) / max(min(va, vb), 1e-12) if va > 0 and vb > 0 else 1.0
        return_beta = 1.0
        rn = min(len(ra), len(rb), 240)
        if rn >= 10:
            rxa, rxb = ra[-rn:], rb[-rn:]
            ma_r, mb_r = sum(rxa) / rn, sum(rxb) / rn
            var_b = sum((v - mb_r) ** 2 for v in rxb)
            if var_b > 1e-14:
                return_beta = sum((x - ma_r) * (y - mb_r) for x, y in zip(rxa, rxb)) / var_b

        beta_change = abs(beta - initial_beta) / max(0.35, abs(beta))
        beta_stable = bool(0.15 <= beta <= 4.0 and beta_change <= 0.45)

        spread_diffs = [spread[i] - spread[i - 1] for i in range(1, len(spread))]
        beta_spread_vol = max(1.0, stdev(spread_diffs) * 10000.0)
        recent_vol = stdev(spread_diffs[-6:])
        base_vol = stdev(spread_diffs[-30:-6]) if len(spread_diffs) > 12 else stdev(spread_diffs[:-6])
        vol_expansion = recent_vol / max(base_vol, 1e-12) if recent_vol > 0 and base_vol > 0 else 1.0

        # Structural stability is deliberately measured over the full long window,
        # not only the adaptive 72h entry mean.
        full_mean = sum(spread_full) / n
        full_sd = stdev(spread_full)
        full_dev = [v - full_mean for v in spread_full]
        full_sd = max(full_sd, 1e-12)
        half = max(12, len(full_dev) // 2)
        if len(full_dev) >= half * 2:
            early_mean = sum(full_dev[:-half]) / max(1, len(full_dev[:-half]))
            late_mean = sum(full_dev[-half:]) / half
            break_z = abs(late_mean - early_mean) / full_sd
        else:
            break_z = 0.0
        thirds = []
        width = max(12, len(full_dev) // 3)
        for i in range(0, len(full_dev), width):
            chunk = full_dev[i:i + width]
            if len(chunk) >= 12:
                thirds.append(sum(chunk) / len(chunk))
        segment_shift_z = max((abs(x) / full_sd for x in thirds), default=0.0)
        structural_break = bool(break_z >= 2.2 or segment_shift_z >= 1.7 or (vol_expansion >= 1.8 and abs(drift_z) >= 1.5))

        def episode_stats(values):
            values = list(values or [])
            if not values:
                return 0, 0.0, 0.0, 0.0
            m = sum(values) / len(values)
            win = sum(1 for v in values if v > 0) / len(values)
            sd_values = stdev(values)
            se = sd_values / math.sqrt(max(1, len(values)))
            # Conservative positive evidence discounts uncertainty by half a standard
            # error; negative evidence remains signed so bad regimes stay uneconomic.
            conservative = max(0.0, m - 0.5 * se) if m >= 0 else m
            return len(values), m, win, conservative

        z_entry = self.live_spread_z_entry()
        horizon = getattr(self, 'evidence_hours', 12)
        z_window = 72 if n >= 120 else max(36, n // 2)
        rev_events = []
        cont_events = []
        if n >= z_window + horizon + 10:
            i = z_window
            while i < n - horizon:
                hist = spread_full[i - z_window:i]
                hsd = stdev(hist)
                if hsd <= 1e-12:
                    i += 1
                    continue
                hmean = sum(hist) / len(hist)
                z_hist = (spread_full[i] - hmean) / hsd
                prior_trend = (spread_full[i] - spread_full[max(0, i - 8)]) / hsd
                forward = (spread_full[i + horizon] - spread_full[i]) / hsd
                if abs(z_hist) >= z_entry:
                    sign = 1.0 if z_hist > 0 else -1.0
                    rev_events.append(-sign * forward)
                    i += horizon
                    continue
                if abs(prior_trend) >= 0.8 and abs(z_hist) < z_entry:
                    sign = 1.0 if prior_trend > 0 else -1.0
                    cont_events.append(sign * forward)
                    i += horizon
                    continue
                i += 1
        rev_n, rev_mean, rev_win, rev_conservative = episode_stats(rev_events)
        cont_n, cont_mean, cont_win, cont_conservative = episode_stats(cont_events)

        stability = mean_reversion - max(0.0, vol_ratio - 1.0) * 0.08 - (0.18 if structural_break else 0.0) - (0.16 if not beta_stable else 0.0)
        stability += min(0.25, rev_conservative * 0.18)
        return {
            'zscore': zscore, 'rawSpreadZscore': raw_z, 'driftZ': drift_z, 'shortDriftZ': short_drift_z, 'meanReversion': mean_reversion,
            'volRatio': vol_ratio, 'volExpansion': vol_expansion, 'spreadVolBps': self.pair_spread_vol_bps(a, b),
            'beta': beta, 'returnBeta': return_beta, 'betaChange': beta_change, 'betaStable': beta_stable,
            'betaZscore': zscore, 'betaSpreadVolBps': beta_spread_vol, 'spreadSd': sd,
            'structuralBreak': structural_break, 'structuralBreakZ': break_z, 'segmentShiftZ': segment_shift_z,
            'conditionalReversionSamples': rev_n, 'conditionalReversionMeanZ': rev_mean,
            'conditionalReversionWinRate': rev_win, 'conditionalReversionConservativeZ': rev_conservative,
            'conditionalContinuationSamples': cont_n, 'conditionalContinuationMeanZ': cont_mean,
            'conditionalContinuationWinRate': cont_win, 'conditionalContinuationConservativeZ': cont_conservative,
            'enoughData': True, 'longEnoughData': n >= 240, 'stability': stability, 'samples': n,
        }

    @staticmethod
    def kline_return_pct(rows, candles_back):
        try:
            closes = [float(r.get('c') or 0) for r in list(rows or []) if float(r.get('c') or 0) > 0]
            if len(closes) <= candles_back:
                return 0.0
            old = closes[-1 - int(candles_back)]
            new = closes[-1]
            return (new - old) / old * 100.0 if old else 0.0
        except Exception:
            return 0.0

    @staticmethod
    def atr_pct(rows, period=14):
        try:
            rows = list(rows or [])[-(period + 1):]
            if len(rows) < 3:
                return 0.0
            trs = []
            prev = None
            for r in rows:
                h, l, c = float(r.get('h') or 0), float(r.get('l') or 0), float(r.get('c') or 0)
                if h <= 0 or l <= 0 or c <= 0:
                    continue
                if prev:
                    trs.append(max(h - l, abs(h - prev), abs(l - prev)) / c * 100)
                prev = c
            return sum(trs[-period:]) / len(trs[-period:]) if trs else 0.0
        except Exception:
            return 0.0

    def short_volatility_bps(self, symbol):
        look = float(self.config.get('volatilityLookbackSec', 120))
        cutoff = time.time() - look
        vals = [p for ts, p in self.market(symbol).get('prices', []) if ts >= cutoff and p > 0]
        if len(vals) < 3:
            return 0.0
        m = sum(vals) / len(vals)
        return (max(vals) - min(vals)) / m * 10000 if m else 0.0

    def momentum_bps(self, symbol):
        look = float(self.config.get('volatilityLookbackSec', 120))
        rows = list(self.market(symbol).get('prices', []))
        if len(rows) < 2:
            return 0.0
        newest_t, newest = rows[-1]
        old = next((p for ts, p in reversed(rows) if newest_t - ts >= look * 0.6), rows[0][1])
        return (newest - old) / old * 10000 if old else 0.0

    def imbalance(self, symbol, depth=5):
        book = self.market(symbol).get('book')
        if not book:
            return 0.0
        bids, asks = levels(book)
        bv = sum(x[1] for x in bids[:depth])
        av = sum(x[1] for x in asks[:depth])
        return (bv - av) / (bv + av) if bv + av > 0 else 0.0

    def timeframe_score(self, symbol):
        """Relative multi-timeframe momentum score used only for spread-pair choice.

        The bot normally holds pairs for tens of minutes to a few hours, so 15m,
        1h and 4h carry almost all weight. The 1d move is only a small context
        term; otherwise a stale daily trend can fight the actual trading horizon.
        Moves are normalized by each symbol's own volatility where possible.
        """
        meta = self.market(symbol).get('meta') or {}
        pa = meta.get('priceAction') or {}
        t = self.market(symbol).get('ticker') or {}
        r15 = float(pa.get('ret15mPct') or 0)
        r4 = float(pa.get('ret4hPct') or 0)
        r1 = float(pa.get('ret1hPct') or 0) if 'ret1hPct' in pa else (r15 + r4) / 2.0
        r24 = float(pa.get('ret24hPct') or t.get('priceChangePercent') or 0)
        atr = float(meta.get('atrPct') or 0)
        def clamp(x):
            return max(-1.0, min(1.0, x))
        if atr > 0:
            scale15 = max(0.05, atr * 0.50)
            scale1 = max(0.06, atr)
            scale4 = max(0.15, atr * 2.0)
            scale24 = max(0.35, atr * 4.9)
            return (
                0.30 * clamp((r15 / scale15) / 1.5) +
                0.40 * clamp((r1 / scale1) / 1.5) +
                0.25 * clamp((r4 / scale4) / 1.5) +
                0.05 * clamp((r24 / scale24) / 1.5)
            )
        return (
            0.30 * clamp(r15 / 0.35) +
            0.40 * clamp(r1 / 0.70) +
            0.25 * clamp(r4 / 1.0) +
            0.05 * clamp(r24 / 3.0)
        )

    def direction_signal(self, symbol):
        imb = self.imbalance(symbol)
        mom = max(-1.0, min(1.0, self.momentum_bps(symbol) / 20.0))
        fund = max(-1.0, min(1.0, -self.funding_ann(symbol) / 25.0))
        score = imb * 1.2 + mom * 0.7 + fund * 0.5
        side = 1 if score > 0.35 else (-1 if score < -0.35 else 0)
        return {'side': side, 'score': score, 'imbalance': imb, 'momentumBps': self.momentum_bps(symbol), 'fundingBias': fund}

    def net_symbol_qty(self, symbol, exclude_strategy=None):
        return sum(int(l['side']) * float(l['qty']) for l in self.state['lots'] if l['symbol'] == symbol and (exclude_strategy is None or l.get('strategy') != exclude_strategy))

    def blocked_reason(self, symbol=None):
        if symbol:
            atr = float((self.market(symbol).get('meta') or {}).get('atrPct') or 0)
            max_atr = float(self.config.get('maxAtrPct', 2))
            if max_atr > 0 and atr > max_atr:
                return f'high volatility: ATR {atr:.2f}% above {max_atr:.2f}%'
            vol = self.short_volatility_bps(symbol)
            max_vol = float(self.config.get('maxVolatilityBps', 45))
            if max_vol > 0 and vol > max_vol:
                return f'high short-term volatility: {vol:.0f}bps above {max_vol:.0f}bps'
        if self.config.get('newsGuardEnabled') and self.news_guard:
            ev = self.news_guard.blocked(self.config.get('newsBeforeMin', 20), self.config.get('newsAfterMin', 10), self.config.get('newsUsdOnly', True))
            if ev:
                return 'major news blackout: ' + (ev.get('title') or 'high-impact event')
        return None

    def execution_error(self, msg):
        lv = self.live_state()
        lv['lastError'] = str(msg)
        self.state['executionErrors'] = int(self.state.get('executionErrors') or 0) + 1
        if self.state['executionErrors'] >= int(float(self.config.get('emergencyErrorCount', 3))):
            if not self.state.get('halted'):
                self.state['halted'] = True
                self.state['riskReason'] = 'emergency shutdown after repeated execution/API errors'
                self.log('risk', self.state['riskReason'])
                if self.config.get('liveTradingEnabled') and self.live_trader:
                    try:
                        asyncio.get_running_loop().create_task(self.live_flatten())
                    except Exception:
                        pass
        else:
            self.log('error', str(msg))

    def execution_ok(self):
        if int(self.state.get('executionErrors') or 0):
            self.state['executionErrors'] = 0
            self.mark_dirty()

    def roundtrip_rate_limited(self):
        cutoff = now_ms() - 3600000
        rows = [int(x) for x in self.state.get('roundTripTimes', []) if int(x) >= cutoff]
        self.state['roundTripTimes'] = rows[-100:]
        return len(rows) >= int(float(self.config.get('maxRoundTripsPerHour', 12)))

    def record_roundtrip(self):
        rows = list(self.state.get('roundTripTimes', []))
        rows.append(now_ms())
        self.state['roundTripTimes'] = rows[-100:]
        self.mark_dirty()

    def symbol_exposure(self, symbol):
        m = self.mark(symbol) or 0
        return sum(abs(float(l['qty'])) * m for l in self.state['lots'] if l['symbol'] == symbol)

    def gross(self):
        return sum(abs(float(l['qty'])) * (self.mark(l['symbol']) or float(l['entry'])) for l in self.state['lots'])

    def unrealized(self):
        total = 0.0
        for l in self.state['lots']:
            m = self.mark(l['symbol'])
            if not m:
                continue
            total += int(l['side']) * (m - float(l['entry'])) * float(l['qty'])
        return total

    def equity(self):
        return float(self.state.get('startingEquityUsd', 0)) + float(self.state.get('realizedNetUsd', 0)) + self.unrealized()

    def active(self):
        return bool(self.config.get('enabled')) and not self.state.get('paused') and not self.state.get('halted') and not self.state.get('killSwitch')

    def update_day(self):
        k = day_key()
        if self.state.get('dayKey') != k:
            self.state['dayKey'] = k
            self.state['dayVolumeUsd'] = 0.0
            self.state['dayStartEquityUsd'] = self.equity()
            self.log('info', 'New UTC day: volume and daily-loss counters reset')
        eq = self.equity()
        if eq > float(self.state.get('peakEquityUsd') or eq):
            self.state['peakEquityUsd'] = eq

    def fill_rate(self, symbol, maker):
        return self.fee_rate(maker)

    def fee_rate(self, maker):
        return float(self.config.get('makerFeeBps' if maker else 'takerFeeBps', 0)) / 10000

    def record_volume(self, notional, maker):
        self.state['volumeTotalUsd'] = float(self.state.get('volumeTotalUsd', 0)) + notional
        self.state['dayVolumeUsd'] = float(self.state.get('dayVolumeUsd', 0)) + notional
        key = 'volumeMakerUsd' if maker else 'volumeTakerUsd'
        self.state[key] = float(self.state.get(key, 0)) + notional

    def strategy_stat(self, symbol, strategy):
        sym = self.state.setdefault('strategyStats', {}).setdefault(symbol, {})
        return sym.setdefault(strategy or 'unknown', {
            'volumeUsd': 0.0, 'makerVolumeUsd': 0.0, 'takerVolumeUsd': 0.0,
            'feesUsd': 0.0, 'realizedCashUsd': 0.0, 'fundingUsd': 0.0,
            'm30BpsSum': 0.0, 'm30NotionalUsd': 0.0, 'm30Count': 0,
            'm120BpsSum': 0.0, 'm120NotionalUsd': 0.0, 'm120Count': 0,
        })

    def record_strategy_stats(self, symbol, strategy, notional, maker, fee, realized_cash):
        row = self.strategy_stat(symbol, strategy)
        row['volumeUsd'] = float(row.get('volumeUsd', 0)) + float(notional)
        key = 'makerVolumeUsd' if maker else 'takerVolumeUsd'
        row[key] = float(row.get(key, 0)) + float(notional)
        row['feesUsd'] = float(row.get('feesUsd', 0)) + float(fee)
        row['realizedCashUsd'] = float(row.get('realizedCashUsd', 0)) + float(realized_cash)
        self.mark_dirty()

    def record_funding_stat(self, symbol, strategy, cash):
        if not cash:
            return
        row = self.strategy_stat(symbol, strategy)
        row['fundingUsd'] = float(row.get('fundingUsd', 0)) + float(cash)
        self.mark_dirty()

    def add_markout(self, fill):
        row = {
            'id': uuid.uuid4().hex[:10], 't': int(fill['t']), 'symbol': fill['symbol'],
            'side': 1 if fill['side'] == 'buy' else -1, 'qty': float(fill['qty']), 'price': float(fill['price']),
            'notional': float(fill['notional']), 'strategy': fill.get('strategy') or 'mm', 'done': {},
        }
        self.state.setdefault('markoutPending', []).append(row)
        self.state['markoutPending'] = self.state['markoutPending'][-200:]
        self.mark_dirty()

    def update_markouts(self):
        pending = list(self.state.get('markoutPending', []))
        if not pending:
            return
        now = time.time()
        keep = []
        for row in pending:
            try:
                elapsed = now - float(row.get('t', 0)) / 1000
                mark = self.mark(row['symbol'])
                if not mark:
                    if elapsed < 300:
                        keep.append(row)
                    continue
                for horizon in (30, 120):
                    hk = str(horizon)
                    if elapsed >= horizon and hk not in row.get('done', {}):
                        bps = int(row['side']) * (mark - float(row['price'])) / float(row['price']) * 10000
                        adverse_usd = -int(row['side']) * (mark - float(row['price'])) * float(row['qty'])
                        row.setdefault('done', {})[hk] = {'bps': bps, 'adverseUsd': adverse_usd, 'mark': mark}
                        stat = self.strategy_stat(row['symbol'], row.get('strategy') or 'mm')
                        stat[f'm{horizon}BpsSum'] = float(stat.get(f'm{horizon}BpsSum', 0)) + bps * float(row['notional'])
                        stat[f'm{horizon}NotionalUsd'] = float(stat.get(f'm{horizon}NotionalUsd', 0)) + float(row['notional'])
                        stat[f'm{horizon}Count'] = int(stat.get(f'm{horizon}Count', 0)) + 1
                        self.mark_dirty()
                if all(str(h) in row.get('done', {}) for h in (30, 120)):
                    out = dict(row)
                    self.state.setdefault('markoutRecent', []).append(out)
                    self.state['markoutRecent'] = self.state['markoutRecent'][-100:]
                    self.mark_dirty()
                elif elapsed < 300:
                    keep.append(row)
            except Exception:
                continue
        self.state['markoutPending'] = keep

    def mm_markout(self, symbol):
        row = self.state.get('strategyStats', {}).get(symbol, {}).get('mm', {})
        out = {'avg30Bps': 0.0, 'avg120Bps': 0.0, 'count30': 0, 'count120': 0}
        for h in (30, 120):
            n = float(row.get(f'm{h}NotionalUsd', 0) or 0)
            out[f'count{h}'] = int(row.get(f'm{h}Count', 0) or 0)
            if n > 0:
                out[f'avg{h}Bps'] = float(row.get(f'm{h}BpsSum', 0) or 0) / n
        return out

    def apply_fill(self, symbol, side, qty, price, strategy, maker, pair_id=None, reduce_same_strategy=True):
        qty = float(qty)
        if qty <= 0 or price <= 0:
            return None
        side = 1 if side > 0 else -1
        notional = qty * price
        fee = notional * self.fill_rate(symbol, maker)
        self.state['feesUsd'] = float(self.state.get('feesUsd', 0)) + fee
        self.state['realizedNetUsd'] = float(self.state.get('realizedNetUsd', 0)) - fee
        self.record_volume(notional, maker)
        remaining = qty
        realized = 0.0
        if reduce_same_strategy:
            for lot in list(self.state['lots']):
                if remaining <= 1e-12:
                    break
                if lot['symbol'] != symbol or lot.get('strategy') != strategy or int(lot['side']) == side:
                    continue
                close_qty = min(float(lot['qty']), remaining)
                realized += int(lot['side']) * (price - float(lot['entry'])) * close_qty
                lot['qty'] = float(lot['qty']) - close_qty
                remaining -= close_qty
                if lot['qty'] <= 1e-12:
                    self.state['lots'].remove(lot)
        open_lot = None
        if remaining > 1e-12:
            # One-way mode means a net position per symbol/strategy. Repeated same-side
            # passive fills average into one lot instead of creating overlapping lots.
            for existing in self.state['lots']:
                if existing['symbol'] != symbol or existing.get('strategy') != strategy or int(existing['side']) != side:
                    continue
                if (existing.get('pairId') or None) != (pair_id or None):
                    continue
                open_lot = existing
                break
            if open_lot:
                old_qty = float(open_lot['qty'])
                open_lot['entry'] = (old_qty * float(open_lot['entry']) + remaining * price) / (old_qty + remaining)
                open_lot['qty'] = old_qty + remaining
            else:
                open_lot = {
                    'id': uuid.uuid4().hex[:10], 'symbol': symbol, 'side': side, 'qty': remaining,
                    'entry': price, 'strategy': strategy, 'pairId': pair_id, 'time': now_ms(), 'funding': 0.0,
                }
                self.state['lots'].append(open_lot)
        self.state['realizedNetUsd'] = float(self.state.get('realizedNetUsd', 0)) + realized
        self.record_strategy_stats(symbol, strategy, notional, maker, fee, realized - fee)
        row = {'t': now_ms(), 'symbol': symbol, 'side': 'buy' if side > 0 else 'sell', 'qty': qty, 'price': price, 'notional': notional, 'fee': fee, 'strategy': strategy, 'maker': maker, 'pairId': pair_id}
        if strategy == 'mm' and maker:
            self.add_markout(row)
        self.state.setdefault('fills', []).append(row)
        if open_lot:
            row['lotId'] = open_lot.get('id')
        self.state['fills'] = self.state['fills'][-300:]
        self.mark_dirty()
        return row

    def close_lots(self, predicate, reason, strategy='risk', maker=False):
        closed = 0
        for lot in list(self.state['lots']):
            if not predicate(lot):
                continue
            side = -int(lot['side'])
            px = self.taker_price(lot['symbol'], side)
            if not px:
                continue
            # Close this exact lot directly so pair/strategy accounting stays intact.
            qty = float(lot['qty'])
            notional = qty * px
            fee = notional * self.fill_rate(lot['symbol'], maker)
            pnl = int(lot['side']) * (px - float(lot['entry'])) * qty - fee
            self.state['feesUsd'] = float(self.state.get('feesUsd', 0)) + fee
            self.state['realizedNetUsd'] = float(self.state.get('realizedNetUsd', 0)) + pnl
            self.record_volume(notional, maker)
            self.record_strategy_stats(lot['symbol'], lot.get('strategy') or strategy, notional, maker, fee, pnl)
            self.state.setdefault('fills', []).append({'t': now_ms(), 'symbol': lot['symbol'], 'side': 'buy' if side > 0 else 'sell', 'qty': qty, 'price': px, 'notional': notional, 'fee': fee, 'strategy': strategy, 'maker': maker, 'pairId': lot.get('pairId'), 'reason': reason})
            self.state['lots'].remove(lot)
            closed += 1
        if closed:
            self.state['fills'] = self.state['fills'][-300:]
            self.mark_dirty()
        return closed

    def taker_price(self, symbol, side):
        bid, ask = self.best(symbol)
        m = self.mark(symbol)
        if not m:
            return None
        slip = float(self.config.get('slippageBps', 0)) / 10000
        if side > 0:
            px = ask[0] if ask else m
            return px * (1 + slip)
        px = bid[0] if bid else m
        return px * (1 - slip)

    def inventory_usd(self, symbol):
        qty = sum(int(l['side']) * float(l['qty']) for l in self.state['lots'] if l['symbol'] == symbol and l.get('strategy') == 'mm')
        return qty * (self.mark(symbol) or 0)

    def mm_inventory_age_min(self, symbol):
        times = [int(l.get('time') or now_ms()) for l in self.state.get('lots', []) if l.get('symbol') == symbol and l.get('strategy') == 'mm']
        if not times:
            return 0.0
        return max(0.0, (now_ms() - min(times)) / 60000)

    def mm_adverse_bps(self, symbol):
        mo = self.mm_markout(symbol)
        if mo.get('count120', 0) >= 2:
            avg = mo.get('avg120Bps', 0.0)
        elif mo.get('count30', 0) >= 2:
            avg = mo.get('avg30Bps', 0.0)
        else:
            return 0.0
        return max(0.0, -float(avg))

    def edge_block_reason(self, symbol, required_half_bps):
        mo = self.mm_markout(symbol)
        min_fills = int(float(self.config.get('mmToxicityMinFills', 6)))
        count120 = int(mo.get('count120', 0))
        count30 = int(mo.get('count30', 0))
        count = max(count120, count30)
        avg = mo.get('avg120Bps', 0.0) if count120 >= max(2, count30 // 2) else mo.get('avg30Bps', 0.0)
        now = time.time()
        cooldowns = self.state.setdefault('symbolCooldowns', {})
        until = float(cooldowns.get(symbol, 0) or 0)
        if until > now:
            return f'toxic markout cooldown ({int((until-now)/60)+1}m)'
        if until:
            cooldowns.pop(symbol, None)
            st = self.strategy_stat(symbol, 'mm')
            for h in (30, 120):
                st[f'm{h}BpsSum'] = 0.0
                st[f'm{h}NotionalUsd'] = 0.0
                st[f'm{h}Count'] = 0
            self.mark_dirty()
        toxic_bps = float(self.config.get('mmToxicityBps', 8))
        if count >= min_fills and avg <= -toxic_bps:
            cooldowns[symbol] = now + float(self.config.get('mmSymbolCooldownMin', 30)) * 60
            self.mark_dirty()
            self.log('risk', f'{symbol} MM cooldown: weighted fill markout {avg:.1f}bps after {count} fills')
            return 'toxic fill markouts'
        adverse = max(0.0, -float(avg)) if count else 0.0
        maker_rebate = max(0.0, -float(self.config.get('makerFeeBps', 0)))
        net_edge = float(required_half_bps) - adverse + maker_rebate
        if count >= 2 and net_edge < float(self.config.get('mmMinNetEdgeBps', 2)):
            return f'negative expected edge ({net_edge:.1f}bps)'
        return None

    def refresh_quote(self, symbol):
        if not self.active() or not self.config.get('makerEnabled'):
            self.state.get('quotes', {}).pop(symbol, None)
            return
        mk = self.market(symbol)
        book = mk.get('book')
        if not book:
            return
        bid, ask = self.best(symbol)
        if not bid or not ask:
            return
        fair = microprice(book) or ((bid[0] + ask[0]) / 2)
        if not fair or fair <= 0:
            return
        block = self.blocked_reason(symbol)
        if block:
            inv = self.inventory_usd(symbol)
            if abs(inv) > 1:
                # Risk/news blocks stop new exposure, but keep a passive opposite-side
                # reduction quote so existing one-way inventory can unwind without a market order.
                base_usd = min(abs(inv), max(float(self.config.get('mmOrderUsd', 75)), float((mk.get('meta') or {}).get('minNotional') or 0)))
                qty = base_usd / fair
                if inv > 0:
                    quote = {'bid': 0.0, 'ask': ask[0], 'bidSize': 0.0, 'askSize': qty, 'ts': time.time(), 'fair': fair, 'reducingOnly': True, 'blockedReason': block}
                else:
                    quote = {'bid': bid[0], 'ask': 0.0, 'bidSize': qty, 'askSize': 0.0, 'ts': time.time(), 'fair': fair, 'reducingOnly': True, 'blockedReason': block}
                mk['quote'] = quote
                self.state.setdefault('quotes', {})[symbol] = {k: round(v, 8) if isinstance(v, float) else v for k, v in quote.items()}
                self.mark_dirty()
            elif mk.get('quote'):
                mk['quote'] = None
                self.state.get('quotes', {}).pop(symbol, None)
                self.log('risk', f'{symbol} market making paused: {block}')
            return
        lastq = mk.get('quote') or {}
        if time.time() - float(lastq.get('ts', 0)) < float(self.config.get('mmRequoteSec', 2)):
            return

        visible_spread_bps = (ask[0] - bid[0]) / fair * 10000
        short_vol_bps = self.short_volatility_bps(symbol)
        required_half_bps = (
            float(self.config.get('mmSpreadBps', 12)) / 2
            + float(self.config.get('mmVolatilityBps', 4))
            + short_vol_bps * 0.15
        )
        adverse_bps = self.mm_adverse_bps(symbol)
        maker_rebate_bps = max(0.0, -float(self.config.get('makerFeeBps', 0)))
        required_half_bps = max(1.0, required_half_bps + adverse_bps * 0.5 - min(4.0, maker_rebate_bps * 0.5))
        inv = self.inventory_usd(symbol)
        maxinv = max(1.0, float(self.config.get('mmMaxInventoryUsd', 150)))
        sig = self.direction_signal(symbol)
        # Positive skew moves both quotes upward (more eager to buy); negative skew moves
        # them downward (more eager to sell/reduce longs). Inventory dominates direction.
        skew_bps = sig['imbalance'] * float(self.config.get('mmImbalanceBps', 6))
        if self.config.get('directionalSignals', True):
            skew_bps += sig['score'] * float(self.config.get('mmDirectionalBiasBps', 4))
        skew_bps += -(inv / maxinv) * float(self.config.get('mmInventorySkewBps', 9))
        if self.config.get('cheapMode', True) and int(sig.get('side') or 0) == 0:
            # Flat markets may still be market-made, but only at a wider edge.
            required_half_bps *= 1.35
        skew = skew_bps / 10000
        half = required_half_bps / 10000
        center = fair * (1 + skew)
        target_bid = center * (1 - half)
        target_ask = center * (1 + half)

        # Cheap mode quotes at the required edge instead of joining a tight touch.
        # Joining the touch maximizes fill probability but usually donates the spread
        # to adverse selection. The legacy behavior remains configurable.
        tick0 = float((mk.get('meta') or {}).get('tickSize') or 0) or fair * 0.000001
        join_touch = bool(self.config.get('mmJoinTouch')) and not bool(self.config.get('cheapMode', True))
        if join_touch and visible_spread_bps <= required_half_bps * 2:
            qbid, qask = bid[0], ask[0]
            directional_steps = min(4, int(abs(skew_bps) / 4)) if abs(skew_bps) >= 2 else 0
            safety_steps = min(3, int(short_vol_bps / 18))
            if skew_bps > 0:
                qask += tick0 * (directional_steps + safety_steps)
                qbid -= tick0 * safety_steps
            elif skew_bps < 0:
                qbid -= tick0 * (directional_steps + safety_steps)
                qask += tick0 * safety_steps
            elif safety_steps:
                qbid -= tick0 * safety_steps
                qask += tick0 * safety_steps
        else:
            qbid, qask = target_bid, target_ask
        # Inventory reduction uses the opposite side more aggressively while staying passive.
        reduce_pct = float(self.config.get('mmReduceInventoryPct', 70)) / 100
        reducing_long = inv > maxinv * reduce_pct
        reducing_short = inv < -maxinv * reduce_pct
        if reducing_long:
            qask = min(qask, ask[0])
            qbid = min(qbid, target_bid)
        elif reducing_short:
            qbid = max(qbid, bid[0])
            qask = max(qask, target_ask)
        # Passive reduction becomes more urgent as inventory ages: move the reducing
        # side inside the spread, but never cross the opposite side.
        inv_age_min = self.mm_inventory_age_min(symbol)
        esc_min = max(1.0, float(self.config.get('mmInventoryEscalationMin', 10)))
        esc_steps = int(inv_age_min / esc_min) if inv_age_min > 0 else 0
        if inv and esc_steps > 0:
            spread = max(0.0, ask[0] - bid[0])
            frac = min(0.45, 0.12 * esc_steps)
            if inv > 0:
                qask = min(qask, ask[0] - spread * frac)
            else:
                qbid = max(qbid, bid[0] + spread * frac)
        # Passive orders must never cross the visible opposite side, even when a
        # strong imbalance/inventory skew moves the theoretical quote through it.
        tick = float((mk.get('meta') or {}).get('tickSize') or 0) or fair * 0.000001
        qbid = min(qbid, ask[0] - tick)
        qask = max(qask, bid[0] + tick)
        if qbid >= qask or qbid <= 0 or qask <= 0:
            return

        base_usd = max(float(self.config.get('mmOrderUsd', 75)), float((mk.get('meta') or {}).get('minNotional') or 0))
        size = base_usd / fair
        bid_size = size if inv < maxinv else 0
        ask_size = size if inv > -maxinv else 0
        if inv > 0:
            bid_size *= max(0.05, 1 - inv / maxinv)
            ask_size *= min(2.0, 1 + inv / maxinv)
        elif inv < 0:
            ask_size *= max(0.05, 1 + inv / maxinv)
            bid_size *= min(2.0, 1 - inv / maxinv)
        if reducing_long:
            bid_size *= 0.2
        elif reducing_short:
            ask_size *= 0.2
        if self.config.get('cheapMode', True):
            # Do not open new inventory when the market-direction signal is flat or adverse.
            # Opposite-side reduction of existing inventory remains allowed.
            sig_side = int(sig.get('side') or 0)
            if (inv > 0 and sig_side <= 0) or (inv == 0 and sig_side < 0):
                bid_size = 0.0
            if (inv < 0 and sig_side >= 0) or (inv == 0 and sig_side > 0):
                ask_size = 0.0
        edge_block = self.edge_block_reason(symbol, required_half_bps)
        if edge_block:
            # Toxicity/negative-edge blocks stop new exposure but never block passive reduction.
            if inv >= 0:
                bid_size = 0.0
            if inv <= 0:
                ask_size = 0.0
        quote = {
            'bid': qbid, 'ask': qask, 'bidSize': bid_size, 'askSize': ask_size, 'ts': time.time(), 'fair': fair,
            'imbalance': sig['imbalance'], 'signalScore': sig['score'], 'volatilityBps': short_vol_bps,
            'adverseBps': adverse_bps, 'edgeBlock': edge_block, 'inventoryAgeMin': inv_age_min,
        }
        mk['quote'] = quote
        self.state.setdefault('quotes', {})[symbol] = {k: round(v, 8) if isinstance(v, float) else v for k, v in quote.items()}
        self.mark_dirty()

    def check_maker_fill(self, symbol, trade):
        if not self.active() or not self.config.get('makerEnabled'):
            return
        q = (self.market(symbol).get('quote') or {})
        if not q:
            return
        participation = float(self.config.get('mmParticipation', 0.25))
        qty = float(trade['sz']) * participation
        fills = []
        # Conservative passive-fill model: a touch is not enough; the aggressive trade must trade through our price.
        if q.get('bidSize', 0) > 0 and trade['px'] < float(q['bid']):
            fills.append((1, min(float(q['bidSize']), qty), float(q['bid'])))
        if q.get('askSize', 0) > 0 and trade['px'] > float(q['ask']):
            fills.append((-1, min(float(q['askSize']), qty), float(q['ask'])))
        for side, fq, px in fills:
            if fq <= 0:
                continue
            mm_qty = sum(int(l['side']) * float(l['qty']) for l in self.state['lots'] if l['symbol'] == symbol and l.get('strategy') == 'mm')
            if side < 0 and mm_qty > 0:
                fq = min(fq, mm_qty)
            elif side > 0 and mm_qty < 0:
                fq = min(fq, -mm_qty)
            if fq <= 1e-12:
                continue
            if self.config.get('oneWayMode', True):
                other_net = self.net_symbol_qty(symbol, exclude_strategy='mm')
                if other_net and (other_net > 0) != (side > 0):
                    continue
            reducing = (side < 0 and mm_qty > 0) or (side > 0 and mm_qty < 0)
            exposure_ok = reducing or self.symbol_exposure(symbol) + fq * px <= float(self.config.get('maxPerSymbolUsd', 75)) * 1.2
            if exposure_ok:
                self.apply_fill(symbol, side, fq, px, 'mm', maker=True)
                if side > 0:
                    q['bidSize'] = max(0.0, float(q.get('bidSize', 0)) - fq)
                else:
                    q['askSize'] = max(0.0, float(q.get('askSize', 0)) - fq)

    def accrue_funding(self, dtsec):
        if dtsec <= 0:
            return
        total = 0.0
        for lot in self.state['lots']:
            t = self.market(lot['symbol']).get('ticker') or {}
            fr = float(t.get('fundingRate') or 0)
            m = self.mark(lot['symbol'])
            if not fr or not m:
                continue
            # Positive funding means longs pay shorts; negative funding means shorts pay longs.
            cash = -int(lot['side']) * float(lot['qty']) * m * fr * (dtsec / 3600)
            lot['funding'] = float(lot.get('funding', 0)) + cash
            self.record_funding_stat(lot['symbol'], lot.get('strategy'), cash)
            total += cash
        if total:
            self.state['fundingUsd'] = float(self.state.get('fundingUsd', 0)) + total
            self.state['realizedNetUsd'] = float(self.state.get('realizedNetUsd', 0)) + total
            self.mark_dirty()

    def pair_lots(self, pair):
        return [l for l in self.state['lots'] if l.get('pairId') == pair.get('id')]

    def pair_value(self, pair):
        price_pnl = 0.0
        funding = 0.0
        gross = 0.0
        for lot in self.pair_lots(pair):
            m = self.mark(lot['symbol'])
            if not m:
                continue
            price_pnl += int(lot['side']) * (m - float(lot['entry'])) * float(lot['qty'])
            funding += float(lot.get('funding', 0))
            gross += float(lot['qty']) * m
        exit_cost = gross * (float(self.config.get('takerFeeBps', 0)) + float(self.config.get('slippageBps', 0))) / 10000
        return price_pnl + funding, price_pnl + funding - exit_cost, gross



    def live_state(self):
        lv = self.state.setdefault('live', {'pace': {'phase': 'idle'}, 'leverageSet': {}, 'lastError': None})
        for k, v in {'liveVolumeUsd': 0.0, 'liveMakerVolumeUsd': 0.0, 'liveTakerVolumeUsd': 0.0, 'liveFeesUsd': 0.0, 'liveDayVolumeUsd': 0.0}.items():
            lv.setdefault(k, v)
        if float(lv.get('liveVolumeUsd') or 0) > 0 and not lv.get('liveTrackingStartNs'):
            lv['liveTrackingStartNs'] = int(float(self.state.get('startedAt') or now_ms()) * 1e6)
        k = day_key()
        if lv.get('liveDayKey') != k:
            lv['liveDayKey'] = k
            lv['liveDayVolumeUsd'] = 0.0
            self.mark_dirty()
        return lv

    def live_ready(self):
        if not self.config.get('liveTradingEnabled') or not self.wallet_store or not self.live_trader:
            return False
        if not self.wallet_store.owner:
            return False
        return (self.wallet_status or {}).get('authorized') is True

    async def live_account(self, force=False):
        if not self.wallet_store or not self.wallet_store.owner:
            return None
        now = time.time()
        cache = self._live_account_cache
        if not force and cache.get('data') is not None and now - float(cache.get('at', 0)) < 2:
            return cache['data']
        data = await self.wallet_store.account()
        cache.update({'at': now, 'data': data})
        return data

    @staticmethod
    def live_pos(account, symbol):
        for p in (account or {}).get('positions') or []:
            if p.get('symbol') == symbol:
                return p
        return None

    @staticmethod
    def live_order(account, order_id):
        for o in (account or {}).get('openOrders') or []:
            row = o.get('openOrder') if isinstance(o.get('openOrder'), dict) else o
            if str(row.get('orderId') or row.get('oid') or '') == str(order_id):
                return row
        return None

    @staticmethod
    def round_qty(qty, inc):
        try:
            inc = float(inc or 0)
        except Exception:
            inc = 0
        if inc <= 0:
            return float(qty)
        return max(0.0, math.floor(float(qty) / inc + 1e-8) * inc)

    def live_record_volume(self, notional, maker, symbol=None, qty=None, price=None, side=None, fee=None, actual=False, fill_time=None):
        notional = float(notional or 0)
        if notional <= 0:
            return
        fee = float(fee) if fee is not None else notional * self.fee_rate(maker)
        lv = self.live_state()
        if not lv.get('liveTrackingStartNs'):
            lv['liveTrackingStartNs'] = int(fill_time or now_ms()) * 1e6
        lv['liveVolumeUsd'] = float(lv.get('liveVolumeUsd', 0)) + notional
        lv['liveDayVolumeUsd'] = float(lv.get('liveDayVolumeUsd', 0)) + notional
        key = 'liveMakerVolumeUsd' if maker else 'liveTakerVolumeUsd'
        lv[key] = float(lv.get(key, 0)) + notional
        lv['liveFeesUsd'] = float(lv.get('liveFeesUsd', 0)) + fee
        if symbol and qty and price:
            self.state.setdefault('fills', []).append({
                't': int(fill_time or now_ms()), 'strategy': 'live-mm', 'symbol': symbol,
                'side': 'buy' if (side or 0) > 0 else 'sell', 'qty': float(qty),
                'price': float(price), 'notional': notional, 'fee': fee, 'maker': bool(maker), 'live': True,
                'actual': bool(actual),
            })
            self.state['fills'] = self.state['fills'][-300:]
        self.mark_dirty()

    async def reconcile_live_fills(self, force=False):
        """Accurately count exchange executions instead of intended order prices.

        Older deployments already counted estimated fills, so the first sync starts a
        cursor at migration time and only new executions are added. Processed fill keys
        are persisted across restarts.
        """
        if not self.live_ready() or not self.live_trader or not hasattr(self.live_trader, 'account_fills'):
            return
        lv = self.live_state()
        now = time.time()
        if not force and now - float(lv.get('fillSyncAt') or 0) < 12:
            return
        lv['fillSyncAt'] = now
        if not lv.get('fillSyncStartNs'):
            lv['fillSyncStartNs'] = time.time_ns()
            self.mark_dirty()
            return
        try:
            rows = await self.live_trader.account_fills()
        except Exception as e:
            lv['lastFillSyncError'] = str(e)[:180]
            return
        lv.pop('lastFillSyncError', None)
        account = getattr(self.live_trader, 'account', '') or getattr(self.wallet_store, 'owner', '')
        processed = list(lv.get('processedFillKeys') or [])
        seen = set(processed)
        added = []
        for x in sorted(rows or [], key=lambda r: int(r.get('timestamp') or 0)):
            if int(x.get('timestamp') or 0) < int(lv.get('fillSyncStartNs') or 0):
                continue
            if account and x.get('maker') != account and x.get('taker') != account:
                continue
            key = ':'.join(str(x.get(k, '')) for k in ('timestamp', 'sequence', 'symbol', 'amount', 'price', 'orderIdMaker', 'orderIdTaker'))
            if key in seen:
                continue
            seen.add(key)
            added.append(key)
            maker = x.get('maker') == account
            qty = float(x.get('amount') or 0)
            price = float(x.get('price') or 0)
            if qty > 0 and price > 0:
                self.live_record_volume(
                    qty * price, maker, symbol=x.get('symbol'), qty=qty, price=price,
                    side=1 if x.get('isBuy') else -1, fee=-float(x.get('fee') or 0), actual=True,
                    fill_time=int(int(x.get('timestamp') or 0) / 1e6),
                )
        if added:
            lv['processedFillKeys'] = (processed + added)[-600:]
            self.mark_dirty()

    def build_closed_position_groups(self, rows, spread_rows=None):
        rows = sorted(list(rows or []), key=lambda x: int(x.get('closeTimeNs') or 0), reverse=True)
        remaining = set(range(len(rows)))
        groups = []

        def leg_summary(indices, long_symbol=None, short_symbol=None, reason=None, hold_min=None, pair_id=None):
            legs = []
            symbols = []
            if long_symbol:
                symbols.append(long_symbol)
            if short_symbol and short_symbol not in symbols:
                symbols.append(short_symbol)
            symbols.extend(sorted({rows[i].get('symbol') for i in indices if rows[i].get('symbol') not in symbols}))
            for symbol in symbols:
                leg_rows = [rows[i] for i in indices if rows[i].get('symbol') == symbol]
                if not leg_rows:
                    continue
                net = sum(float(x.get('netUsd') or 0) for x in leg_rows)
                side = leg_rows[0].get('side') or ('long' if symbol == long_symbol else 'short')
                legs.append({'symbol': symbol, 'side': side, 'netUsd': net, 'qty': sum(float(x.get('qty') or 0) for x in leg_rows)})
            close_ns = max(int(rows[i].get('closeTimeNs') or 0) for i in indices)
            reasons = [str(rows[i].get('reason') or 'closed') for i in indices]
            return {
                'pair': len(legs) > 1, 'pairId': pair_id, 'long': long_symbol, 'short': short_symbol, 'symbol': legs[0].get('symbol') if len(legs) == 1 else None,
                'side': legs[0].get('side') if len(legs) == 1 else None, 'legs': legs,
                'netUsd': sum(float(x.get('netUsd') or 0) for x in legs),
                'closeTime': int(close_ns / 1e6), 'closeTimeNs': close_ns,
                'holdMin': float(hold_min if hold_min is not None else max(float(rows[i].get('holdMin') or 0) for i in indices)),
                'reason': reason or (reasons[0] if len(set(reasons)) == 1 else ' / '.join(sorted(set(reasons)))),
            }

        # Prefer exact spread-pair metadata when available. This avoids accidentally
        # grouping unrelated manual closes that merely happened at a similar time.
        for sp in sorted(list(spread_rows or []), key=lambda x: int(x.get('closeTime') or 0), reverse=True):
            long_s, short_s = sp.get('long'), sp.get('short')
            close_ns = int(sp.get('closeTime') or 0) * 1000000
            if not long_s or not short_s or not close_ns:
                continue
            indices = [i for i in sorted(remaining) if rows[i].get('symbol') in (long_s, short_s) and abs(int(rows[i].get('closeTimeNs') or 0) - close_ns) <= 180000000000]
            have = {rows[i].get('symbol') for i in indices}
            if long_s in have and short_s in have:
                raw_reason = str(sp.get('reason') or 'pair close')
                reason = raw_reason
                if ' net $' in reason:
                    reason = reason.split(' net $', 1)[0]
                group = leg_summary(indices, long_s, short_s, reason, sp.get('holdMin'), sp.get('pairId'))
                if float(group.get('netUsd') or 0) < 0 and self.live_spread_profit_close_reason(raw_reason):
                    group['reason'] = reason.replace(' positive', '') + f' trigger; final net ${float(group.get("netUsd") or 0):.2f}'
                groups.append(group)
                remaining.difference_update(indices)

        # Fallback for non-spread/manual paired closes: opposite sides in different
        # symbols, opened together and closed together.
        for i in sorted(list(remaining), key=lambda x: int(rows[x].get('closeTimeNs') or 0), reverse=True):
            if i not in remaining:
                continue
            row = rows[i]
            best = None
            for j in remaining:
                if i == j:
                    continue
                other = rows[j]
                if other.get('symbol') == row.get('symbol') or other.get('side') == row.get('side'):
                    continue
                close_diff = abs(int(other.get('closeTimeNs') or 0) - int(row.get('closeTimeNs') or 0))
                open_diff = abs(int(other.get('openTimeNs') or 0) - int(row.get('openTimeNs') or 0))
                if close_diff <= 90000000000 and open_diff <= 30000000000:
                    if best is None or close_diff < best[0]:
                        best = (close_diff, j)
            if best is not None:
                j = best[1]
                long_row = row if row.get('side') == 'long' else rows[j]
                short_row = row if row.get('side') == 'short' else rows[j]
                groups.append(leg_summary([i, j], long_row.get('symbol'), short_row.get('symbol')))
                remaining.discard(i); remaining.discard(j)
            else:
                groups.append(leg_summary([i], row.get('symbol') if row.get('side') == 'long' else None, row.get('symbol') if row.get('side') == 'short' else None))
                remaining.discard(i)

        return sorted(groups, key=lambda x: int(x.get('closeTimeNs') or 0), reverse=True)

    def spread_pair_fill_fallback_rows(self, closed_rows, spread_closed):
        """Reconstruct missing closed-position legs from actual fill cashflows.

        BULK position-history rows occasionally omit a very short lifecycle even when
        the raw fills exist. The dedicated spread account does not intentionally
        overlap the same symbol in concurrent pairs, so if all buys/sells for that
        symbol net flat inside the pair window, their cashflow minus recorded fees is
        a reliable fallback. Funding is not present in fill rows and is therefore left
        at zero; this is still much better than dropping the leg entirely.
        """
        fills = [x for x in (self.state.get('fills') or []) if x.get('live') and x.get('actual') and x.get('symbol')]
        if not fills:
            return []
        out = []
        for sp in list(spread_closed or []):
            close_ms = int(sp.get('closeTime') or 0)
            hold_min = float(sp.get('holdMin') or 0)
            if close_ms <= 0 or hold_min < 0:
                continue
            open_ms = int(close_ms - hold_min * 60000.0)
            close_ns = close_ms * 1000000
            open_ns = open_ms * 1000000
            for symbol, side in ((sp.get('long'), 'long'), (sp.get('short'), 'short')):
                if not symbol:
                    continue
                # If position history has any lifecycle row closing in this pair window,
                # trust the exchange row and do not create a duplicate fallback.
                exists = False
                for row in closed_rows or []:
                    if row.get('symbol') != symbol:
                        continue
                    row_close = int(row.get('closeTimeNs') or 0)
                    if row_close and abs(row_close - close_ns) <= 240000000000:
                        exists = True
                        break
                if exists:
                    continue
                start_ms = open_ms - 120000
                end_ms = close_ms + 120000
                rows = [x for x in fills if x.get('symbol') == symbol and start_ms <= int(x.get('t') or 0) <= end_ms]
                rows = sorted(rows, key=lambda x: int(x.get('t') or 0))
                if len(rows) < 2:
                    continue
                signed_qty = 0.0
                gross_qty = 0.0
                cash = 0.0
                fee_cost = 0.0
                buy_qty = sell_qty = 0.0
                for x in rows:
                    qty = float(x.get('qty') or 0)
                    price = float(x.get('price') or 0)
                    if qty <= 0 or price <= 0:
                        continue
                    buy = str(x.get('side') or '').lower() == 'buy'
                    signed_qty += qty if buy else -qty
                    gross_qty += qty
                    buy_qty += qty if buy else 0.0
                    sell_qty += 0.0 if buy else qty
                    cash += qty * price if not buy else -qty * price
                    fee_cost += max(0.0, float(x.get('fee') or 0))
                # Require a complete flat round-trip; otherwise a partial fill window
                # would produce meaningless PnL and could corrupt statistics.
                if gross_qty <= 0 or buy_qty <= 0 or sell_qty <= 0 or abs(signed_qty) > gross_qty * 0.03:
                    continue
                net = cash - fee_cost
                out.append({
                    'symbol': symbol, 'side': side,
                    'qty': gross_qty / 2.0, 'closeTime': close_ms,
                    'holdMin': hold_min,
                    'netUsd': net, 'realizedPnlUsd': cash,
                    'feesUsd': -fee_cost, 'fundingUsd': 0.0,
                    'openPrice': 0.0, 'closePrice': 0.0,
                    'reason': 'closed', 'closeTimeNs': close_ns, 'openTimeNs': open_ns,
                    'syntheticFromFills': True,
                })
        return out

    async def reconcile_live_economics(self, force=False):
        """Calculate live economic net from exchange positions, not equity snapshots.

        Closed-position rows contain realizedPnl, signed fees and funding. Current
        positions contribute unrealizedPnl plus their signed fees/funding. All
        available closed rows since live-volume tracking started are included so
        the cost numerator matches all-time tracked live volume rather than resetting
        each UTC day.
        """
        if not self.live_ready() or not self.live_trader or not hasattr(self.live_trader, 'account_positions_history'):
            return
        lv = self.live_state()
        now = time.time()
        if not force and now - float(lv.get('economicSyncAt') or 0) < 20:
            return
        lv['economicSyncAt'] = now
        try:
            rows = await self.live_trader.account_positions_history()
            account = await self.live_account()
        except Exception as e:
            lv['lastEconomicSyncError'] = str(e)[:180]
            return
        lv.pop('lastEconomicSyncError', None)
        tracking_start_ns = int(lv.get('liveTrackingStartNs') or 0)
        closed_net = 0.0
        closed_rows = []
        for x in rows or []:
            close_ns = int(x.get('closeTime') or 0)
            if tracking_start_ns and close_ns < tracking_start_ns:
                continue
            net_row = float(x.get('realizedPnl') or 0) + float(x.get('fees') or 0) + float(x.get('funding') or 0)
            closed_net += net_row
            qty = float(x.get('quantity') or x.get('maxQuantity') or 0)
            open_ns = int(x.get('openTime') or 0)
            closed_rows.append({
                'symbol': x.get('symbol'), 'side': 'long' if qty > 0 else 'short',
                'qty': abs(qty), 'closeTime': int(close_ns / 1e6) if close_ns else 0,
                'holdMin': max(0.0, (close_ns - open_ns) / 1e9 / 60.0) if close_ns and open_ns else 0.0,
                'netUsd': net_row, 'realizedPnlUsd': float(x.get('realizedPnl') or 0),
                'feesUsd': float(x.get('fees') or 0), 'fundingUsd': float(x.get('funding') or 0),
                'openPrice': float(x.get('avgOpenPrice') or 0), 'closePrice': float(x.get('avgClosePrice') or 0),
                'reason': x.get('closeReason') or 'closed', 'closeTimeNs': close_ns, 'openTimeNs': open_ns,
            })
        spread_state = self.live_state().get('spread') or {}
        spread_closed = spread_state.get('closedPairs') or []
        fallback_rows = self.spread_pair_fill_fallback_rows(closed_rows, spread_closed)
        if fallback_rows:
            closed_rows.extend(fallback_rows)
            closed_net += sum(float(x.get('netUsd') or 0) for x in fallback_rows)
        closed_rows = sorted(closed_rows, key=lambda x: int(x.get('closeTimeNs') or 0))
        lv['closedPositions'] = closed_rows[-40:]
        groups = self.build_closed_position_groups(closed_rows[-40:], spread_closed)
        lv['closedPositionGroups'] = groups[:10]
        stats = self.live_spread_stats(spread_state) if spread_state else None
        by_pair_id = {str(x.get('pairId') or ''): x for x in groups if x.get('pairId')}
        for row in spread_closed:
            group = by_pair_id.get(str(row.get('pairId') or ''))
            if not group or row.get('actualSynced'):
                continue
            old_net = float(row.get('netUsd') or 0)
            actual_net = float(group.get('netUsd') or 0)
            row['estimatedNetUsd'] = old_net
            row['netUsd'] = actual_net
            row['actualNetUsd'] = actual_net
            row['legNetUsd'] = {x.get('symbol'): float(x.get('netUsd') or 0) for x in group.get('legs') or []}
            row['actualSynced'] = True
            reason_text = str(row.get('reason') or '')
            if actual_net < 0 and self.live_spread_profit_close_reason(reason_text) and 'final net' not in reason_text:
                row['triggerReason'] = reason_text
                row['reason'] = reason_text + f'; final net ${actual_net:.2f}'
            if stats:
                self.live_spread_stats_replace_net(stats, old_net, actual_net)
        open_net = 0.0
        for p in (account or {}).get('positions') or []:
            open_net += float(p.get('unrealizedPnl') or 0) + float(p.get('fees') or 0) + float(p.get('funding') or 0)
        net = closed_net + open_net
        lv['liveEconomicClosedUsd'] = closed_net
        lv['liveEconomicOpenUsd'] = open_net
        lv['liveEconomicNetUsd'] = net
        lv['liveEconomicCostUsd'] = -net
        self.mark_dirty()

    def dynamic_passive_price(self, symbol, side, reducing=False):
        bid, ask = self.best(symbol)
        mark = self.mark(symbol)
        if not bid or not ask:
            return (bid[0] if side > 0 and bid else (ask[0] if side < 0 and ask else mark))
        meta = self.market(symbol).get('meta') or {}
        tick = float(meta.get('tickSize') or 0) or max(mark or bid[0], 1) * 0.000001
        spread = max(0.0, ask[0] - bid[0])
        if spread <= tick * 2:
            if self.config.get('cheapMode', True) and not reducing:
                return (bid[0] - tick) if side > 0 else (ask[0] + tick)
            return bid[0] if side > 0 else ask[0]
        sig = self.direction_signal(symbol)
        score = float(sig.get('score') or 0)
        if reducing:
            # Exit priority is simultaneous maker execution, but do not give up
            # meaningful edge in artificially wide books. Tight production spreads can
            # be quoted near the touch; wide spreads stay nearer mid-market.
            spread_bps = spread / max(mark or ((bid[0] + ask[0]) / 2), 1e-12) * 10000.0
            frac = 0.80 if spread_bps <= 15.0 else 0.48
        else:
            # More conviction = deeper inside the spread; high volatility makes the quote more patient.
            aligned = score if side > 0 else -score
            frac = max(0.05, min(0.42, 0.16 + aligned * 0.20))
            if self.config.get('cheapMode', True):
                frac *= 0.55
        frac /= (1 + self.short_volatility_bps(symbol) / 120)
        improvement = spread * frac
        if side > 0:
            return min(ask[0] - tick, bid[0] + improvement)
        return max(bid[0] + tick, ask[0] - improvement)

    def live_price_qty(self, symbol, side, usd, reducing=False):
        price = self.dynamic_passive_price(symbol, side, reducing)
        if not price:
            return None, None
        meta = self.market(symbol).get('meta') or {}
        tick = float(meta.get('tickSize') or 0)
        if tick > 0:
            price = math.floor(price / tick) * tick if side > 0 else math.ceil(price / tick) * tick
        qty = self.round_qty(usd / price, meta.get('sizeIncrement'))
        return price, qty

    def live_effective_leverage(self, symbol):
        base = max(1.0, float(self.config.get('liveLeverage', 1) or 1))
        if not self.config.get('liveVolatilityLeverageEnabled', True):
            return base
        lev = base
        vol = self.short_volatility_bps(symbol)
        max_vol = float(self.config.get('maxVolatilityBps', 70) or 70)
        regime = float((self.market(symbol).get('ticker') or {}).get('regimeVol') or 0)
        max_regime = float(self.config.get('scannerMaxRegimeVol', 35) or 35)
        if (max_vol > 0 and vol > max_vol) or (max_regime > 0 and regime > max_regime):
            lev = min(lev, 3.0)
        elif (max_vol > 0 and vol > max_vol * 0.65) or (max_regime > 0 and regime > max_regime * 0.75):
            lev = min(lev, 8.0)
        return max(1.0, lev)

    async def ensure_live_leverage(self, symbol):
        lv = self.live_state()
        lev = self.live_effective_leverage(symbol)
        current = float(lv.setdefault('leverageSet', {}).get(symbol) or 0)
        if current == lev:
            return
        # Safety reductions apply immediately. Restoring a higher leverage cap is
        # deliberately delayed so borderline volatility does not churn 20x -> 8x -> 20x.
        if current and lev > current:
            changed = float((lv.setdefault('leverageSetAt', {}).get(symbol)) or 0)
            wait = float(self.config.get('liveLeverageRestoreSec', 600) or 600)
            if changed and time.time() - changed < wait:
                return
        await self.live_trader.set_leverage(symbol, lev)
        lv['leverageSet'][symbol] = lev
        lv.setdefault('leverageSetAt', {})[symbol] = time.time()
        self.log('info', f'Live leverage cap set to {lev}x for {symbol}')

    @staticmethod
    def live_order_side(order):
        if 'isBuy' in order:
            return 1 if order.get('isBuy') else -1
        if 'is_buy' in order:
            return 1 if order.get('is_buy') else -1
        side = str(order.get('side') or order.get('b') or '').lower()
        if side in ('buy', 'b', 'true', '1'):
            return 1
        if side in ('sell', 's', 'false', '0'):
            return -1
        return 0

    @staticmethod
    def live_resting_oid(res):
        for st in res.get('statuses') or []:
            if isinstance(st, dict):
                resting = st.get('resting') or st.get('filled') or {}
                if isinstance(resting, dict):
                    oid = resting.get('oid') or resting.get('orderId')
                    if oid:
                        return str(oid)
        return str(res.get('orderId') or res.get('order_id') or '') or None

    @staticmethod
    def live_open_order_row(od):
        return od.get('openOrder') if isinstance(od, dict) and isinstance(od.get('openOrder'), dict) else od

    @staticmethod
    def live_trigger_price(order):
        trig = order.get('trigger')
        if isinstance(trig, dict):
            try:
                return float(trig.get('px') or trig.get('price') or 0)
            except Exception:
                return 0.0
        try:
            return float(order.get('triggerPrice') or order.get('trigger_price') or 0)
        except Exception:
            return 0.0

    def live_protective_orders(self, open_orders, symbol):
        rows = []
        for od in open_orders or []:
            o = self.live_open_order_row(od) or {}
            if o.get('symbol') != symbol:
                continue
            typ = str(o.get('orderType') or o.get('order_type') or '').replace('_', '').lower()
            if typ in ('stop', 'stoplimit', 'takeprofit') or isinstance(o.get('trigger'), dict):
                rows.append(o)
        return rows

    def live_effective_qty(self, symbol, qty, mark):
        qty = float(qty or 0)
        if not qty:
            return 0.0
        meta = self.market(symbol).get('meta') or {}
        min_notional = float(meta.get('minNotional') or 0)
        inc = float(meta.get('sizeIncrement') or 0)
        if abs(qty) * float(mark or 0) < max(1.0, min_notional * 0.2):
            return 0.0
        if inc > 0 and abs(qty) < inc * 0.5:
            return 0.0
        return qty

    def live_mm_hard_stop_price(self, symbol, qty, entry, mark):
        meta = self.market(symbol).get('meta') or {}
        atr_pct = float(meta.get('atrPct') or 0)
        min_pct = float(self.config.get('liveMmHardStopMinPct', 0.8))
        max_pct = max(min_pct, float(self.config.get('liveMmHardStopMaxPct', 4.0)))
        dist_pct = atr_pct * float(self.config.get('liveMmHardStopAtrMult', 2.0)) if atr_pct > 0 else min_pct
        dist_pct = max(min_pct, min(max_pct, dist_pct))
        raw = float(entry) * (1 - dist_pct / 100) if qty > 0 else float(entry) * (1 + dist_pct / 100)
        tick = float(meta.get('tickSize') or 0)
        if tick > 0:
            return math.floor(raw / tick) * tick if qty > 0 else math.ceil(raw / tick) * tick
        return raw

    async def reconcile_live_mm_protection(self, symbol, pos, mark, open_orders, row):
        prot = self.live_protective_orders(open_orders, symbol)
        seen = {str(o.get('orderId') or o.get('oid') or '') for o in prot}
        for po in (((pos or {}).get('protection') or {}).get('orders') or []):
            if not isinstance(po, dict):
                continue
            oid = str(po.get('orderId') or po.get('oid') or '')
            if oid and oid not in seen:
                cp = dict(po)
                cp['symbol'] = symbol
                cp['_nestedProtection'] = True
                prot.append(cp)
                seen.add(oid)
        qty = self.live_effective_qty(symbol, float((pos or {}).get('size') or 0), mark)
        if not self.config.get('liveMmHardStopEnabled', True) or not qty:
            for o in prot:
                await self.cancel_live_mm_order(symbol, o.get('orderId') or o.get('oid'))
            row.update({'hardStopOrderId': None, 'hardStopPrice': None, 'hardStopSize': None, 'hardStopPlacedAt': None, 'hardStopStatus': None, 'hardStopStatusTs': 0, 'hardStopStatusDetail': ''})
            return
        meta = self.market(symbol).get('meta') or {}
        tick = float(meta.get('tickSize') or 0) or mark * 0.000001
        inc = float(meta.get('sizeIncrement') or 0)
        qty_abs = self.round_qty(abs(qty), inc)
        if qty_abs <= 0:
            qty_abs = abs(qty)
        entry = float((pos or {}).get('entry') or mark)
        stop = self.live_mm_hard_stop_price(symbol, qty, entry, mark)
        long = qty > 0
        invalid = (long and stop >= mark) or (not long and stop <= mark)
        if invalid:
            # If price is already through where the hard stop should have been, do not place a
            # wrong-side trigger. Close once with reduce-only market instead of leaving inventory naked.
            if time.time() - float(row.get('hardCloseTs') or 0) > 20:
                row['hardCloseTs'] = time.time()
                try:
                    await self.live_trader.place_market(symbol, not long, qty_abs, reduce_only=True, slippage_bps=float(self.config.get('liveMmHardStopSlippageBps', 80)))
                    self.log('risk', f'LIVE MM {symbol} hard-stop level already crossed; reduce-only market close sent')
                except Exception as e:
                    self.execution_error('Live MM hard-stop market close failed: ' + str(e))
            return
        size_tol = max(inc * 2, qty_abs * 0.03)
        price_tol = max(tick * 1.5, stop * float(self.config.get('liveMmHardStopReplaceBps', 100.0) or 100.0) / 10000.0)
        tracked_id = str(row.get('hardStopOrderId') or '')
        tracked_ok = bool(
            tracked_id
            and abs(float(row.get('hardStopPrice') or 0) - stop) <= price_tol
            and abs(float(row.get('hardStopSize') or 0) - qty_abs) <= size_tol
        )
        visible_tracked = tracked_id and any(str(o.get('orderId') or o.get('oid') or '') == tracked_id for o in prot)
        if tracked_ok and not visible_tracked:
            if time.time() - float(row.get('hardStopStatusTs') or 0) > 4:
                try:
                    st = await self.live_trader.order_status(symbol, tracked_id)
                    row['hardStopStatus'] = st.get('state') or 'unknown'
                    row['hardStopStatusDetail'] = st.get('status') or ''
                except Exception:
                    row['hardStopStatus'] = 'unknown'
                    row['hardStopStatusDetail'] = ''
                row['hardStopStatusTs'] = time.time()
            state = row.get('hardStopStatus')
            if state in ('resting', 'trigger_pending'):
                row.update({'hardStopPrice': stop, 'hardStopSize': qty_abs})
                return
            if state in ('missing', 'terminal', 'triggered', 'filled'):
                row['hardStopOrderId'] = None
            elif time.time() - float(row.get('hardStopPlacedAt') or 0) < 15:
                return
        match = None
        for o in prot:
            trig = self.live_trigger_price(o)
            try:
                osize = abs(float(o.get('originalSize') or o.get('size') or 0))
            except Exception:
                osize = 0.0
            size_matches = abs(osize - qty_abs) <= size_tol or (o.get('_nestedProtection') and not osize)
            if trig and abs(trig - stop) <= price_tol and size_matches:
                match = o
                break
        oid_match = str((match or {}).get('orderId') or (match or {}).get('oid') or '')
        for o in prot:
            oid = str(o.get('orderId') or o.get('oid') or '')
            if oid and oid != oid_match:
                await self.cancel_live_mm_order(symbol, oid)
        if match:
            row.update({'hardStopOrderId': oid_match, 'hardStopPrice': stop, 'hardStopSize': qty_abs})
            return
        if oid_match:
            await self.cancel_live_mm_order(symbol, oid_match)
        try:
            res = await self.live_trader.place_stop(symbol, not long, qty_abs, stop, slippage_bps=float(self.config.get('liveMmHardStopSlippageBps', 80)))
            statuses = json.dumps(res.get('statuses') or []).lower()
            if 'rejected' in statuses or 'cancelled' in statuses:
                self.execution_error(f'Live MM hard stop rejected for {symbol}: ' + statuses[:220])
                return
            oid = self.live_resting_oid(res)
            row.update({'hardStopOrderId': oid, 'hardStopPrice': stop, 'hardStopSize': qty_abs, 'hardStopPlacedAt': time.time(), 'hardStopStatus': None, 'hardStopStatusTs': 0})
            self.log('trade', f'LIVE MM {symbol} hard stop {"above" if not long else "below"} at {stop:.8f} for {qty_abs:.8f}')
        except Exception as e:
            self.execution_error('Live MM hard-stop placement failed: ' + str(e))

    def live_mm_soft_loss_usd(self, symbol, inv_usd):
        atr_pct = float((self.market(symbol).get('meta') or {}).get('atrPct') or 0)
        pct = atr_pct * float(self.config.get('liveMmSoftLossAtrMult', 1.2)) if atr_pct > 0 else float(self.config.get('liveMmSoftLossFallbackPct', 0.8))
        return max(float(self.config.get('liveMmSoftLossMinUsd', 0.08)), abs(inv_usd) * pct / 100)

    def live_mm_quote(self, symbol, inv_usd, force_reduce=False, reduce_frac=0.0):
        mk = self.market(symbol)
        book = mk.get('book')
        if not book:
            return None
        bid, ask = self.best(symbol)
        if not bid or not ask:
            return None
        fair = microprice(book) or ((bid[0] + ask[0]) / 2)
        if not fair or fair <= 0:
            return None
        tick = float((mk.get('meta') or {}).get('tickSize') or 0) or fair * 0.000001
        maxinv = max(1.0, float(self.config.get('liveMmMaxInventoryUsd', 50)))
        min_notional = float((mk.get('meta') or {}).get('minNotional') or 0)
        order_usd = min(float(self.config.get('liveMmOrderUsd', 25)), float(self.config.get('liveMaxOrderUsd', 50)))
        if order_usd < min_notional:
            return {'bid': 0, 'ask': 0, 'bidSize': 0, 'askSize': 0, 'edgeBlock': 'below exchange minimum at live cap', 'ts': time.time(), 'fair': fair}
        if force_reduce and abs(inv_usd) > 1:
            qty = min(abs(inv_usd), order_usd) / fair
            spread = max(0.0, ask[0] - bid[0])
            if inv_usd > 0:
                price = ask[0]
                if reduce_frac > 0 and spread > tick:
                    price = max(bid[0] + tick, ask[0] - spread * min(0.45, reduce_frac))
                return {'bid': 0, 'ask': price, 'bidSize': 0, 'askSize': qty, 'reducingOnly': True, 'edgeBlock': 'soft loss/age reduction', 'ts': time.time(), 'fair': fair}
            price = bid[0]
            if reduce_frac > 0 and spread > tick:
                price = min(ask[0] - tick, bid[0] + spread * min(0.45, reduce_frac))
            return {'bid': price, 'ask': 0, 'bidSize': qty, 'askSize': 0, 'reducingOnly': True, 'edgeBlock': 'soft loss/age reduction', 'ts': time.time(), 'fair': fair}
        block = self.blocked_reason(symbol)
        if block:
            if abs(inv_usd) <= 1:
                return {'bid': 0, 'ask': 0, 'bidSize': 0, 'askSize': 0, 'edgeBlock': block, 'ts': time.time(), 'fair': fair}
            qty = min(abs(inv_usd), order_usd) / fair
            if inv_usd > 0:
                return {'bid': 0, 'ask': ask[0], 'bidSize': 0, 'askSize': qty, 'reducingOnly': True, 'edgeBlock': block, 'ts': time.time(), 'fair': fair}
            return {'bid': bid[0], 'ask': 0, 'bidSize': qty, 'askSize': 0, 'reducingOnly': True, 'edgeBlock': block, 'ts': time.time(), 'fair': fair}
        short_vol_bps = self.short_volatility_bps(symbol)
        adverse_bps = self.mm_adverse_bps(symbol)
        required_half_bps = max(1.0, float(self.config.get('mmSpreadBps', 16)) / 2 + float(self.config.get('mmVolatilityBps', 4)) + short_vol_bps * 0.15 + adverse_bps * 0.5)
        sig = self.direction_signal(symbol)
        skew_bps = sig['imbalance'] * float(self.config.get('mmImbalanceBps', 6))
        if self.config.get('directionalSignals', True):
            skew_bps += sig['score'] * float(self.config.get('mmDirectionalBiasBps', 4))
        skew_bps += -(inv_usd / maxinv) * float(self.config.get('mmInventorySkewBps', 9))
        if self.config.get('cheapMode', True) and int(sig.get('side') or 0) == 0:
            required_half_bps *= 1.35
        center = fair * (1 + skew_bps / 10000)
        half = required_half_bps / 10000
        qbid = center * (1 - half)
        qask = center * (1 + half)
        if inv_usd > 0:
            qask = min(qask, ask[0])
        elif inv_usd < 0:
            qbid = max(qbid, bid[0])
        qbid = min(qbid, ask[0] - tick)
        qask = max(qask, bid[0] + tick)
        if qbid >= qask or qbid <= 0 or qask <= 0:
            return None
        size = order_usd / fair
        bid_size = size if inv_usd < maxinv else 0.0
        ask_size = size if inv_usd > -maxinv else 0.0
        if inv_usd > 0:
            bid_size *= max(0.05, 1 - inv_usd / maxinv)
            ask_size = min(ask_size * min(2.0, 1 + inv_usd / maxinv), abs(inv_usd) / fair)
        elif inv_usd < 0:
            ask_size *= max(0.05, 1 + inv_usd / maxinv)
            bid_size = min(bid_size * min(2.0, 1 - inv_usd / maxinv), abs(inv_usd) / fair)
        if self.config.get('cheapMode', True):
            sig_side = int(sig.get('side') or 0)
            if (inv_usd > 0 and sig_side <= 0) or (inv_usd == 0 and sig_side < 0):
                bid_size = 0.0
            if (inv_usd < 0 and sig_side >= 0) or (inv_usd == 0 and sig_side > 0):
                ask_size = 0.0
        edge_block = self.edge_block_reason(symbol, required_half_bps)
        if edge_block:
            if inv_usd >= 0:
                bid_size = 0.0
            if inv_usd <= 0:
                ask_size = 0.0
        return {'bid': qbid, 'ask': qask, 'bidSize': bid_size, 'askSize': ask_size, 'ts': time.time(), 'fair': fair, 'edgeBlock': edge_block, 'volatilityBps': short_vol_bps, 'signalScore': sig['score']}

    def live_mm_round(self, symbol, side, price, qty):
        meta = self.market(symbol).get('meta') or {}
        tick = float(meta.get('tickSize') or 0)
        if tick > 0:
            price = math.floor(price / tick) * tick if side > 0 else math.ceil(price / tick) * tick
        qty = self.round_qty(qty, meta.get('sizeIncrement'))
        if qty <= 0 or price <= 0:
            return None, 0
        if qty * price < float(meta.get('minNotional') or 0):
            return price, 0
        return price, qty

    async def cancel_live_mm_order(self, symbol, order_id):
        if not order_id:
            return
        try:
            await self.live_trader.cancel(symbol, order_id)
        except Exception as e:
            self.log('error', f'Live MM cancel failed for {symbol}: {e}')

    async def stop_live_mm(self):
        lv = self.live_state()
        rows = (lv.get('mm') or {})
        account = None
        try:
            account = await self.live_account(force=True)
        except Exception:
            account = None
        open_orders = (account or {}).get('openOrders') or []
        for symbol, row in list(rows.items()):
            await self.cancel_live_mm_order(symbol, row.get('bidOrderId'))
            await self.cancel_live_mm_order(symbol, row.get('askOrderId'))
            for od in open_orders:
                o = od.get('openOrder') if isinstance(od.get('openOrder'), dict) else od
                if o.get('symbol') == symbol and not o.get('reduceOnly'):
                    await self.cancel_live_mm_order(symbol, o.get('orderId') or o.get('oid'))
            row.update({'bidOrderId': None, 'askOrderId': None, 'enabled': False})
        self.mark_dirty()

    def live_spread_state(self):
        st = self.live_state().setdefault('spread', {'phase': 'idle', 'cooldownUntil': 0, 'rescueTs': {}, 'pairs': []})
        st.setdefault('pairs', [])
        st.setdefault('rescueTs', [])
        st.setdefault('closedPairs', [])
        self.live_spread_stats(st)
        return st

    @staticmethod
    def live_spread_stats_add(stats, row):
        net = float(row.get('netUsd') or 0)
        stats['count'] = int(stats.get('count') or 0) + 1
        stats['holdMin'] = float(stats.get('holdMin') or 0) + float(row.get('holdMin') or 0)
        if net > 0:
            stats['wins'] = int(stats.get('wins') or 0) + 1
            stats['winUsd'] = float(stats.get('winUsd') or 0) + net
        elif net < 0:
            stats['losses'] = int(stats.get('losses') or 0) + 1
            stats['lossUsd'] = float(stats.get('lossUsd') or 0) + net

    @staticmethod
    def live_spread_stats_replace_net(stats, old_net, new_net):
        old_net = float(old_net or 0)
        new_net = float(new_net or 0)
        if old_net > 0:
            stats['wins'] = max(0, int(stats.get('wins') or 0) - 1)
            stats['winUsd'] = float(stats.get('winUsd') or 0) - old_net
        elif old_net < 0:
            stats['losses'] = max(0, int(stats.get('losses') or 0) - 1)
            stats['lossUsd'] = float(stats.get('lossUsd') or 0) - old_net
        if new_net > 0:
            stats['wins'] = int(stats.get('wins') or 0) + 1
            stats['winUsd'] = float(stats.get('winUsd') or 0) + new_net
        elif new_net < 0:
            stats['losses'] = int(stats.get('losses') or 0) + 1
            stats['lossUsd'] = float(stats.get('lossUsd') or 0) + new_net

    def live_spread_stats(self, st):
        stats = st.setdefault('stats', {})
        if not stats.get('initialized'):
            for key in ('count', 'wins', 'losses'):
                stats[key] = 0
            for key in ('winUsd', 'lossUsd', 'holdMin'):
                stats[key] = 0.0
            for row in st.get('closedPairs') or []:
                self.live_spread_stats_add(stats, row)
            stats['initialized'] = True
        return stats

    @staticmethod
    def live_spread_pair_keys():
        return (
            'pairId','phase','long','short','first','firstSide','targetUsd','entryOrderId','entryPrice','entryQty',
            'entryStartedAt','entryLastActionAt','entryRepriceCount','entryVolumeRecorded','scoreDiff','hedgeOrderId',
            'hedgeStartedAt','hedgeQty','estCostsUsd','openedAt','closeReason','closeStartedAt','closeOrderIds',
            'closeQty','closePrices','closeVolumeRecorded','forcedMarketClose','pairDefinition','regimeMode','spreadZScore','spreadDriftZ','meanReversion','volRatio','volExpansion','spreadVolBps','betaSpreadVolBps','beta','betaZscore','structuralBreak','structuralBreakZ','spreadShortDriftZ','expectedEvidenceZ','expectedEvidenceSamples','expectedEvidenceWinRate','conditionalReversionMeanZ','conditionalContinuationMeanZ','betaStable','residualBetaGap','spreadModelVersion','closeMode',
            'worstNetUsd','bestNetUsd','realizedPnlUsd','qtyProgress','pendingReductionFees','realizedBackfilled','realizedEvents','profitExitBlockedUntil','firstCloseFillAt','firstCloseLegFlatAt','closeLegRepriced','manualCloseRequested',
            'emergencySince','emergencyStartNet','emergencyReason','deRisked','deRiskedAt'
        )

    def live_spread_pairs(self, st):
        pairs = st.setdefault('pairs', [])
        # Backward-compatible migration from the original single-pair state shape.
        if st.get('long') and st.get('short'):
            pair = {'pairId': 'legacy'}
            for key in self.live_spread_pair_keys():
                if key in st:
                    pair[key] = st.pop(key)
            pair.setdefault('phase', 'open')
            pairs.insert(0, pair)
        return pairs

    def live_spread_sync_root(self, st):
        pairs = st.setdefault('pairs', [])
        if not pairs:
            st['phase'] = 'idle'
        elif any(p.get('phase') == 'entry' for p in pairs):
            st['phase'] = 'entry'
        elif any(p.get('phase') == 'closing' for p in pairs):
            st['phase'] = 'closing'
        elif any(p.get('phase') == 'hedging' for p in pairs):
            st['phase'] = 'hedging'
        else:
            st['phase'] = 'open'
        return st['phase']

    def live_qty_pos(self, account, symbol):
        pos = self.live_pos(account, symbol)
        if not pos:
            return None, 0.0
        mark = self.mark(symbol) or float(pos.get('mark') or pos.get('entry') or 0)
        qty = self.live_effective_qty(symbol, float(pos.get('size') or 0), mark)
        return pos, qty

    def configured_spread_pairs(self, allowed_groups=None):
        allowed_groups = set(allowed_groups) if allowed_groups is not None else None
        out = []
        for group, key in (('crypto', 'liveCryptoPairs'), ('tradfi', 'liveStockPairs')):
            if allowed_groups is not None and group not in allowed_groups:
                continue
            if group == 'tradfi' and not self.config.get('liveSpreadUseTradFi', True):
                continue
            for priority, item in enumerate(self.config.get(key) or []):
                parts = str(item or '').upper().replace(' ', '').split('/')
                if len(parts) != 2 or not parts[0] or not parts[1] or parts[0] == parts[1]:
                    continue
                a, b = parts
                # Hard rule: never mix crypto and stock/TradFi legs in one pair.
                if spread_pair_group(a, b) != group:
                    continue
                out.append({'a': a, 'b': b, 'group': group, 'priority': priority})
        return out

    def live_spread_feedback_adjustment(self, a, b, mode=None):
        """Adaptive pair/regime feedback from recent exchange-corrected outcomes.

        This deliberately stays simple and bounded: a few losses should reduce,
        not permanently disable, a pair. Actual-synced rows replace estimates in
        place, so recent rows naturally improve as exchange history arrives.
        """
        try:
            spread = (self.live_state().get('spread') or {})
            rows = spread.get('closedPairs') or []
            wanted = sorted([a, b])
            pair_rows = [r for r in rows if sorted([r.get('long'), r.get('short')]) == wanted]
            if len(pair_rows) < 3:
                return 0.0, {'pairCount': len(pair_rows)}
            def score(rows):
                if len(rows) < 3:
                    return 0.0
                nets = [float(r.get('netUsd') or 0) for r in rows]
                wins = sum(1 for x in nets if x > 0)
                avg = sum(nets) / len(nets)
                win_rate = wins / len(nets)
                return max(-0.65, min(0.30, (win_rate - 0.5) * 0.45 + max(-0.45, min(0.25, avg / 4.0))))
            pair_adj = score(pair_rows)
            mode_rows = [r for r in pair_rows if mode and r.get('regimeMode') == mode]
            mode_adj = score(mode_rows) if len(mode_rows) >= 3 else pair_adj
            adj = pair_adj * 0.70 + mode_adj * 0.30
            return max(-0.80, min(0.35, adj)), {'pairCount': len(pair_rows), 'modeCount': len(mode_rows), 'pairAdjustment': pair_adj, 'modeAdjustment': mode_adj}
        except Exception:
            return 0.0, {}

    def live_spread_choice(self, exclude=None, allowed_groups=None, ranked=False):
        exclude = set(exclude or [])
        rows = {}
        for symbol in list(self.selected or []):
            group = market_group(symbol)
            if symbol in exclude or group not in ('crypto', 'tradfi'):
                continue
            if group == 'tradfi' and not self.config.get('liveSpreadUseTradFi', True):
                continue
            if not self.mark(symbol) or not self.market(symbol).get('book'):
                continue
            if self.blocked_reason(symbol):
                continue
            sig = dict(self.direction_signal(symbol) or {})
            tf_score = self.timeframe_score(symbol)
            sig['timeframeScore'] = tf_score
            sig['priceAction'] = dict((self.market(symbol).get('meta') or {}).get('priceAction') or {})
            # Pair direction is a 15m/1h/4h relative-strength decision. Raw
            # direction_signal is dominated by very short-term order-book imbalance,
            # which is useful for execution timing but is often mean-reverting/toxic
            # as a directional input. Keep it only as a small confirmation term.
            micro_confirmation = float(sig.get('score') or 0) * 0.35
            combined = micro_confirmation + float(self.config.get('liveSpreadTfWeight', 1.5)) * 1.45 * tf_score
            sig['combinedScore'] = combined
            rows[symbol] = (combined, sig)
        if len(rows) < 2:
            return None

        min_diff = float(self.config.get('liveSpreadMinScoreDiff', 0.55))
        audit_scoring = getattr(self, 'audit_candidate_scoring', False) and ranked
        min_corr = float(self.config.get('liveSpreadMinCorrelation', 0.55))
        corr_weight = float(self.config.get('liveSpreadCorrelationWeight', 1.0))
        z_entry = self.live_spread_z_entry()
        volume_mode = self.spread_volume_mode()
        min_mr = float(self.config.get('liveSpreadMinMeanReversion', 0.12) or 0.12)
        max_vol_ratio = float(self.config.get('liveSpreadMaxVolRatio', 3.0) or 3.0)
        crypto_fee = float(self.config.get('takerFeeBps', 3.5))
        idiosyncratic = {'ZEC-USD', 'PUMP-USD', 'MON-USD', 'HYPE-USD'}
        candidates = []
        best = None

        def commit_candidate(candidate):
            nonlocal best
            if ranked and candidate and float(candidate.get("feedbackAdjustment") or 0) > -0.65:
                candidates.append(candidate)
            if candidate and (best is None or float(candidate.get('quality') or 0) > float(best.get('quality') or 0)):
                best = candidate

        for pair_def in self.configured_spread_pairs(allowed_groups):
            a, b = pair_def['a'], pair_def['b']
            if a not in rows or b not in rows:
                continue
            a_score, a_sig = rows[a]
            b_score, b_sig = rows[b]
            corr = self.pair_correlation(a, b)
            if corr < min_corr:
                continue
            metrics = self.pair_spread_metrics(a, b)
            enough = bool(metrics.get('enoughData'))
            vol_ratio = float(metrics.get('volRatio') or 1.0)
            vol_expansion = float(metrics.get('volExpansion') or 1.0)
            mean_reversion = float(metrics.get('meanReversion') or 0.0)
            z_raw = float(metrics.get('zscore') or 0.0)
            drift_raw = float(metrics.get('driftZ') or 0.0)
            if enough and vol_ratio > max_vol_ratio:
                continue
            high_idio = a in idiosyncratic or b in idiosyncratic
            # Equal-dollar execution is intentional, but it is not beta/volatility
            # neutral. Reject relationships whose residual broad-market exposure is
            # clearly too large instead of pretending equal notional means hedged.
            return_beta = float(metrics.get('returnBeta') or 1.0)
            residual_beta_gap = abs(return_beta - 1.0)
            max_residual_beta_gap = 0.28 if high_idio else 0.45
            allowed_vol_ratio = min(max_vol_ratio, 1.8 if high_idio else 2.0)
            beta_hedge_available = (audit_scoring and metrics.get('betaStable') and
                                    0.15 <= return_beta <= 4.0 and
                                    0.15 <= float(metrics.get('beta') or 0) <= 4.0 and
                                    abs(return_beta - float(metrics['beta'])) / float(metrics['beta']) <= 0.35)
            if enough and ((residual_beta_gap > max_residual_beta_gap and not beta_hedge_available) or vol_ratio > allowed_vol_ratio):
                continue
            long_enough = bool(metrics.get('longEnoughData', True))
            beta_stable = bool(metrics.get('betaStable', True))
            if enough and long_enough and not beta_stable:
                continue
            if metrics.get('structuralBreak') and long_enough:
                continue
            if high_idio and enough:
                # ZEC/PUMP/MON-style coins have strong idiosyncratic moves. They
                # are allowed only when the relationship is unusually solid.
                if not long_enough:
                    continue
                if corr < max(min_corr, 0.68) or vol_ratio > min(max_vol_ratio, 2.2):
                    continue
                if metrics.get('structuralBreak') or not beta_stable:
                    continue

            first = None
            fee_saving = 0.0
            pair_candidates = []

            def consider(candidate):
                if candidate:
                    pair_candidates.append(candidate)

            def shared_quality(long, short, edge, mode):
                nonlocal first, fee_saving
                first = short
                hedge = long
                fee_saving = max(0.0, crypto_fee - self.taker_fee_bps(hedge))
                quality = edge + corr_weight * (corr - min_corr) + fee_saving / 10.0 - pair_def['priority'] * 0.03
                if enough:
                    quality += mean_reversion * 0.30
                    quality -= max(0.0, vol_ratio - 1.5) * 0.16
                    quality -= max(0.0, vol_expansion - 1.30) * 0.15
                    if metrics.get('structuralBreak'):
                        quality -= 0.28
                    if not beta_stable:
                        quality -= 0.22
                    if not long_enough:
                        quality -= 0.12
                    evidence_key = 'conditionalReversionConservativeZ' if mode == 'mean-reversion' else 'conditionalContinuationConservativeZ'
                    evidence_z = float(metrics.get(evidence_key) or 0.0)
                    quality += max(-0.45, min(0.65, evidence_z)) * 0.35
                    if high_idio:
                        quality -= 0.18
                feedback, feedback_detail = self.live_spread_feedback_adjustment(a, b, mode)
                quality += feedback
                return {
                    'long': long, 'short': short, 'first': first, 'scoreDiff': edge,
                    'longSignal': rows[long][1], 'shortSignal': rows[short][1],
                    'correlation': corr, 'quality': quality, 'hedgeFeeBps': self.taker_fee_bps(hedge),
                    'assetGroups': sorted({market_group(long), market_group(short)}),
                    'pairGroup': pair_def['group'], 'pairPriority': pair_def['priority'],
                    'pairDefinition': pair_def['a'] + '/' + pair_def['b'],
                    'regimeMode': mode, 'spreadZScore': z_raw, 'spreadDriftZ': drift_raw, 'spreadShortDriftZ': metrics.get('shortDriftZ'),
                    'meanReversion': mean_reversion, 'volRatio': vol_ratio, 'volExpansion': vol_expansion,
                    'beta': metrics.get('beta'), 'betaZscore': metrics.get('betaZscore'),
                    'betaSpreadVolBps': metrics.get('betaSpreadVolBps'), 'structuralBreak': metrics.get('structuralBreak'),
                    'structuralBreakZ': metrics.get('structuralBreakZ'), 'spreadVolBps': metrics.get('spreadVolBps'),
                    'rawSpreadZscore': metrics.get('rawSpreadZscore'), 'betaStable': metrics.get('betaStable'),
                    'betaChange': metrics.get('betaChange'), 'longEnoughData': metrics.get('longEnoughData'),
                    'spreadSamples': metrics.get('samples'), 'segmentShiftZ': metrics.get('segmentShiftZ'),
                    'spreadSd': metrics.get('spreadSd'), 'returnBeta': metrics.get('returnBeta'),
                    'residualBetaGap': residual_beta_gap,
                    'conditionalReversionSamples': metrics.get('conditionalReversionSamples'),
                    'conditionalReversionMeanZ': metrics.get('conditionalReversionMeanZ'),
                    'conditionalReversionWinRate': metrics.get('conditionalReversionWinRate'),
                    'conditionalReversionConservativeZ': metrics.get('conditionalReversionConservativeZ'),
                    'conditionalContinuationSamples': metrics.get('conditionalContinuationSamples'),
                    'conditionalContinuationMeanZ': metrics.get('conditionalContinuationMeanZ'),
                    'conditionalContinuationWinRate': metrics.get('conditionalContinuationWinRate'),
                    'conditionalContinuationConservativeZ': metrics.get('conditionalContinuationConservativeZ'),
                    'expectedEvidenceZ': metrics.get('conditionalReversionConservativeZ') if mode == 'mean-reversion' else metrics.get('conditionalContinuationConservativeZ'),
                    'expectedEvidenceSamples': metrics.get('conditionalReversionSamples') if mode == 'mean-reversion' else metrics.get('conditionalContinuationSamples'),
                    'expectedEvidenceWinRate': metrics.get('conditionalReversionWinRate') if mode == 'mean-reversion' else metrics.get('conditionalContinuationWinRate'),
                    'feedbackAdjustment': feedback, 'feedbackDetail': feedback_detail,
                    'enoughSpreadData': enough,
                }

            # Momentum candidate: retain the proven continuation logic, but penalize
            # expensive long legs in mean-reverting spreads and reward drift alignment.
            if a_score >= b_score:
                mom_long, mom_short, diff = a, b, a_score - b_score
            else:
                mom_long, mom_short, diff = b, a, b_score - a_score
            # Paper-only research: bounded relaxation of secondary score, never risk gates.
            signal_floor = min_diff * (0.75 if audit_scoring else 1.0)
            if diff >= signal_floor:
                orient = 1.0 if mom_long == a else -1.0
                z_oriented = z_raw * orient
                beta_z_oriented = float(metrics.get('betaZscore') if metrics.get('betaZscore') is not None else z_raw) * orient
                if enough:
                    # Beta-adjusted spread location removes ordinary co-movement and
                    # is blended with the raw spread rather than replacing it.
                    z_oriented = z_oriented * 0.65 + beta_z_oriented * 0.35
                drift_oriented = drift_raw * orient
                edge = diff
                overextended_momentum = False
                if enough:
                    if drift_oriented > 0.4:
                        edge += min(0.45, drift_oriented * 0.18)
                    elif drift_oriented < -0.5:
                        edge -= min(0.65, abs(drift_oriented) * 0.30)
                    extreme_z = max(2.20, z_entry * 1.8)
                    if high_idio:
                        # High-beta/idiosyncratic coins reverse violently once the
                        # spread is already stretched. Do not chase expensive momentum
                        # in these names; either wait for pullback continuation or use
                        # the explicit mean-reversion regime instead.
                        extreme_z = min(extreme_z, max(1.50, z_entry * 1.25))
                    if z_oriented > extreme_z and drift_oriented > 0.70:
                        # Chasing a spread after it has already expanded several
                        # standard deviations is poor for a small-profit/high-win-rate
                        # bot, even when raw momentum still points the same way.
                        overextended_momentum = True
                    elif z_oriented > z_entry:
                        penalty = min(0.90, z_oriented * (0.25 + mean_reversion) * 0.42)
                        if drift_oriented > 0.8:
                            penalty *= 0.70
                        if vol_expansion > 1.30:
                            penalty *= 1.25
                        edge -= penalty
                    elif z_oriented < -z_entry and drift_oriented > 0.20:
                        # Best momentum location: the intended long leg is still cheap
                        # versus the short leg, but the spread has started moving in
                        # the intended direction. This is a pullback-continuation entry.
                        edge += min(0.40, -z_oriented * (0.15 + mean_reversion) * 0.22)
                    if abs(z_oriented) < 0.35 and abs(drift_oriented) < 0.30:
                        edge -= 0.18
                if high_idio and enough:
                    # HYPE/ZEC-type pairs produced the large tail losses. They may
                    # only be used for statistically meaningful locations: either a
                    # pullback-continuation where the intended long leg is still cheap,
                    # or the separate mean-reversion candidate below. Never chase
                    # expensive momentum or trade them merely because book noise is strong.
                    if z_oriented > -z_entry:
                        overextended_momentum = True
                # Hard entry-location gate: momentum is allowed only as continuation
                # after a pullback/early consolidation, never as late chasing after
                # the spread has already expanded. This deliberately converts weak
                # momentum-versus-mean-reversion conflicts into no-trade.
                momentum_location_ok = True
                if enough:
                    short_drift_oriented = float(metrics.get('shortDriftZ') if metrics.get('shortDriftZ') is not None else drift_raw) * orient
                    loc_relax = 0.75 if volume_mode else 1.0
                    trend_established = drift_oriented >= ((0.20 if high_idio else 0.10) * loc_relax)
                    continuation_resumed = short_drift_oriented >= ((0.35 if high_idio else 0.20) * loc_relax)
                    continuation_confirmed = trend_established and continuation_resumed
                    max_location_z = max(0.30, z_entry * (0.52 if volume_mode else 0.45))
                    hard_expansion_z = min((1.25 if high_idio else 1.70) if volume_mode else (1.20 if high_idio else 1.60), max(0.9, z_entry * 1.15))
                    pullback_or_early = z_oriented <= max_location_z
                    momentum_location_ok = continuation_confirmed and pullback_or_early and z_oriented <= hard_expansion_z
                if not overextended_momentum and momentum_location_ok and edge >= signal_floor * (0.55 if volume_mode else 0.70):
                    consider(shared_quality(mom_long, mom_short, edge, 'momentum'))

            # Mean-reversion candidate: when the spread is statistically stretched,
            # prefer the cheap/expensive orientation only if the expensive leg is no
            # longer receiving strong continuation confirmation.
            beta_z_signal = float(metrics.get('betaZscore') if metrics.get('betaZscore') is not None else z_raw)
            z_signal = z_raw * 0.65 + beta_z_signal * 0.35 if enough else z_raw
            cond_rev_mean = float(metrics.get('conditionalReversionMeanZ') or 0.0)
            cond_rev_samples = int(metrics.get('conditionalReversionSamples') or 0)
            cond_rev_win = float(metrics.get('conditionalReversionWinRate') or 0.0)
            # AR(1) is only a secondary quality input. The hard evidence gate is
            # direct: after similar historical z-score extremes, the spread must
            # actually have reverted often enough. A z-score alone is not a trade.
            if volume_mode:
                conditional_reversion_valid = cond_rev_samples >= 3 and cond_rev_mean >= max(0.04, min_mr * 0.55) and cond_rev_win >= 0.40
            else:
                conditional_reversion_valid = cond_rev_samples >= 4 and cond_rev_mean >= max(0.08, min_mr) and cond_rev_win >= 0.45
            if enough and long_enough and beta_stable and abs(z_signal) >= z_entry and conditional_reversion_valid:
                if z_signal > 0:
                    rev_long, rev_short, expensive, cheap = b, a, a, b
                else:
                    rev_long, rev_short, expensive, cheap = a, b, b, a
                expensive_score, cheap_score = rows[expensive][0], rows[cheap][0]
                continuation_gap = expensive_score - cheap_score
                expensive_trend = drift_raw if expensive == a else -drift_raw
                risk = max(0.0, continuation_gap) * 0.40 + max(0.0, expensive_trend) * 0.40
                if vol_expansion > 1.35 and expensive_trend > 0:
                    risk += (vol_expansion - 1.35) * 0.20
                confirmation = max(0.0, -continuation_gap) * 0.12 + max(0.0, -expensive_trend) * 0.18
                rev_edge = (abs(z_signal) - z_entry * 0.55) * (0.60 + mean_reversion) + confirmation - risk
                # Do not fade a spread while the expensive leg is still receiving
                # strong continuation confirmation. That is precisely the unstable
                # momentum/mean-reversion contradiction zone; no trade is better
                # than letting a weak classifier choose the opposite direction.
                continuation_still_strong = continuation_gap >= max(0.45, min_diff * 0.65) or expensive_trend >= 1.0
                if rev_edge >= min_diff * (0.32 if volume_mode else 0.45) and not continuation_still_strong:
                    consider(shared_quality(rev_long, rev_short, rev_edge, 'mean-reversion'))

            # Regime selection is a hard gate, not a blended directional score.
            # If the strategies independently want opposite positions, the regime is
            # ambiguous and the correct decision is no trade. If they agree on
            # direction, that agreement is confirmation rather than conflict.
            orientations = {(c.get('long'), c.get('short')) for c in pair_candidates}
            if len(orientations) == 1:
                for candidate in pair_candidates:
                    commit_candidate(candidate)

        if ranked:
            return sorted(candidates, key=lambda row: row["quality"], reverse=True)
        if best is not None and float(best.get('feedbackAdjustment') or 0) <= -0.65:
            return None
        return best

    def live_book_depth_usd(self, symbol, depth=5):
        book = self.market(symbol).get('book')
        if not book:
            return 0.0
        bids, asks = levels(book)
        return sum(p * q for p, q in bids[:depth]) + sum(p * q for p, q in asks[:depth])

    def live_spread_entry_liquidity_reason(self, choice, target_usd):
        target = float(target_usd or 0)
        max_spread = float(self.config.get('liveSpreadMaxEntrySpreadBps', 20.0) or 20.0)
        depth_mult = float(self.config.get('liveSpreadMinEntryDepthMult', 1.5) or 1.5)
        min_volume = float(self.config.get('scannerMinVolume24hUsd', 25000) or 25000)
        max_vol = float(self.config.get('maxVolatilityBps', 70) or 70)
        for symbol in (choice.get('long'), choice.get('short')):
            bid, ask = self.best(symbol)
            mark = self.mark(symbol)
            if bid and ask and mark:
                spread_bps = max(0.0, ask[0] - bid[0]) / mark * 10000.0
                if max_spread > 0 and spread_bps > max_spread:
                    return f'{symbol} order-book spread {spread_bps:.1f}bps above {max_spread:.1f}bps'
            depth = self.live_book_depth_usd(symbol)
            if target > 0 and depth < target * depth_mult:
                return f'{symbol} visible depth ${depth:.0f} below {depth_mult:.1f}x leg size'
            volume24 = float((self.market(symbol).get('ticker') or {}).get('quoteVolume') or 0)
            if min_volume > 0 and volume24 < min_volume * 1.5:
                return f'{symbol} 24h volume ${volume24:.0f} too low for spike conditions'
            short_vol = self.short_volatility_bps(symbol)
            if max_vol > 0 and short_vol > max_vol * 0.95:
                return f'{symbol} short volatility {short_vol:.0f}bps too close to pause threshold'
        return None

    def live_spread_expected_economics(self, choice, target_usd):
        """Conservative pre-trade cost model for the paired structure.

        The passive first entry and both passive exits are maker volume; the hedge
        is the only intentional taker leg. Funding is not credited in pre-trade
        economics because there is no minimum hold time and carry is uncertain.
        """
        target = float(target_usd or 0)
        maker_notional = target * 3.0
        first = choice.get('first') or choice.get('short')
        hedge = choice.get('long') if first == choice.get('short') else choice.get('short')
        taker_bps = self.taker_fee_bps(hedge)
        taker_cost = target * (taker_bps + float(self.config.get('slippageBps', 0))) / 10000.0
        maker_cost = maker_notional * float(self.config.get('makerFeeBps', 0)) / 10000.0
        carry_apr = self.funding_ann(choice.get('short')) - self.funding_ann(choice.get('long'))
        funding_credit = 0.0
        exit_cost = taker_cost + maker_cost
        cost = exit_cost - funding_credit
        # The exit rule is a configurable net take-profit, so a fixed percentage
        # target would be the wrong entry economics benchmark. Instead compare the all-in cost
        # with the pair's observed relative-spread volatility on combined gross notional.
        # If normal spread movement cannot plausibly cover fees plus slippage, the trade is
        # economically unfavorable even before direction risk. Because positive-only exits
        # can hold a hedged pair for hours, use an eight-hour volatility horizon rather
        # than requiring the cost to be covered inside a single one-hour candle.
        spread_vol_bps = self.pair_spread_vol_bps(choice.get('long'), choice.get('short'))
        horizon_vol_bps = spread_vol_bps * math.sqrt(8.0)
        evidence_z = float(choice.get('expectedEvidenceZ') or 0.0)
        evidence_samples = int(choice.get('expectedEvidenceSamples') or 0)
        if self.spread_volume_mode() and evidence_z > 0:
            regime = str(choice.get('regimeMode') or '')
            mean_key = 'conditionalReversionMeanZ' if regime == 'mean-reversion' else 'conditionalContinuationMeanZ'
            mean_evidence = float(choice.get(mean_key) or 0.0)
            # Volume mode still discounts the raw mean by 35%, but does not apply
            # the stricter half-standard-error conservative bound used in quality mode.
            evidence_z = max(evidence_z, mean_evidence * 0.65)
        spread_sd = float(choice.get('spreadSd') or 0.0)
        use_evidence = spread_sd > 0 and evidence_samples > 0
        if self.spread_volume_mode() and evidence_z <= 0:
            # Volume mode is explicitly volume-first. Negative or absent historical
            # evidence already lowers candidate quality, but must not become a hard
            # dollar-entry veto; otherwise the mode can scan for many hours without
            # ever trading. Quality mode keeps the strict signed evidence gate.
            use_evidence = False
        if use_evidence:
            # Conditional forward outcomes are normalized in units of historical
            # spread standard deviation. Convert the conservative signed outcome
            # back into an approximate log-relative move. Equal-notional pair PnL
            # is leg-notional times relative spread move, not twice that amount.
            expected_move = evidence_z * spread_sd
            profit_target = target * expected_move
            evidence_based = True
        else:
            # Fallback for volume mode and legacy tests/custom objects without
            # statistical evidence. Relative spread volatility applies once to
            # each equal-notional leg pair.
            profit_target = max(0.03, target * horizon_vol_bps / 10000.0)
            expected_move = profit_target / target if target > 0 else 0.0
            evidence_based = False
        return {
            'costUsd': cost, 'profitTargetUsd': profit_target,
            'netTargetUsd': profit_target - cost, 'fundingCreditUsd': funding_credit,
            'takerCostUsd': taker_cost, 'makerCostUsd': maker_cost, 'takerFeeBps': taker_bps, 'exitCostUsd': exit_cost,
            'spreadVolBps': spread_vol_bps, 'horizonVolBps': horizon_vol_bps,
            'expectedMove': expected_move, 'expectedEvidenceZ': evidence_z,
            'expectedEvidenceSamples': evidence_samples, 'evidenceBased': evidence_based,
        }

    def live_spread_random_leg_usd(self):
        legacy = float(self.config.get('liveMmOrderUsd', 25) or 25)
        lo = float(self.config.get('liveSpreadMinLegUsd', legacy * 0.8) or legacy * 0.8)
        hi = float(self.config.get('liveSpreadMaxLegUsd', legacy * 1.2) or legacy * 1.2)
        if lo <= 0:
            lo = max(1.0, legacy * 0.8)
        if hi <= 0:
            hi = max(lo, legacy * 1.2)
        if hi < lo:
            lo, hi = hi, lo
        return round(random.uniform(lo, hi), 2), lo, hi

    def live_spread_dynamic_target(self, choice, base_usd, account, min_allowed_usd=0.0):
        target = float(base_usd or 0)
        if target <= 0:
            return 0.0, {'reason': 'zero base size'}
        factors = []
        if self.config.get('liveDynamicSizing', True):
            for symbol in (choice.get('long'), choice.get('short')):
                t = self.market(symbol).get('ticker') or {}
                regime = float(t.get('regimeVol') or t.get('fairVol') or 0)
                max_regime = float(self.config.get('scannerMaxRegimeVol', 35) or 35)
                if max_regime > 0 and regime > max_regime * 0.75:
                    factors.append(max(0.45, max_regime / max(regime, 1e-9) * 0.75))
                volume24 = float(t.get('quoteVolume') or 0)
                min_volume = float(self.config.get('scannerMinVolume24hUsd', 25000) or 25000)
                if volume24 < min_volume * 2:
                    factors.append(0.65)
                elif volume24 < min_volume * 4:
                    factors.append(0.82)
                depth = self.live_book_depth_usd(symbol)
                if depth and depth < target * 5:
                    factors.append(max(0.5, depth / (target * 5)))
                short_vol = self.short_volatility_bps(symbol)
                max_vol = float(self.config.get('maxVolatilityBps', 70) or 70)
                if max_vol > 0 and short_vol > max_vol * 0.65:
                    factors.append(0.72)
            if factors:
                target *= max(0.35, min(factors))
        # Enforce configured total and per-symbol exposure caps before both legs open.
        gross = 0.0
        per_symbol = {}
        for p in (account or {}).get('positions') or []:
            symbol = p.get('symbol')
            notional = abs(float(p.get('size') or 0) * float(p.get('mark') or p.get('entry') or 0))
            gross += notional
            per_symbol[symbol] = per_symbol.get(symbol, 0.0) + notional
        max_gross = float(self.config.get('maxGrossUsd', 0) or 0)
        if max_gross > 0:
            target = min(target, max(0.0, (max_gross - gross) / 2.0))
        max_per = float(self.config.get('maxPerSymbolUsd', 0) or 0)
        if max_per > 0:
            for symbol in (choice.get('long'), choice.get('short')):
                target = min(target, max(0.0, max_per - per_symbol.get(symbol, 0.0)))
        min_required = 0.0
        for symbol in (choice.get('long'), choice.get('short')):
            meta = self.market(symbol).get('meta') or {}
            min_required = max(min_required, float(meta.get('minNotional') or 0))
        required_floor = max(min_required, float(min_allowed_usd or 0))
        if target < required_floor:
            return 0.0, {'reason': f'dynamic/exposure size ${target:.2f} below minimum ${required_floor:.2f}', 'factors': factors}
        return target, {'factors': factors, 'sizeFactor': target / float(base_usd or target or 1)}

    @staticmethod
    def live_fill_key(fill):
        return ':'.join(str(fill.get(k, '')) for k in ('t', 'symbol', 'side', 'qty', 'price', 'maker'))

    def live_spread_correct_realized_events(self, pair, realized):
        """Correct mark-estimated partial/reduction PnL using exact actual fills.

        Quantity watching is fast but only knows mark price. Fill reconciliation is
        slower yet exact. Events are therefore first booked conservatively at mark,
        then corrected once when the matching exchange fill(s) arrive. This avoids
        double-counting while making partial de-risk/close accounting exact enough
        for subsequent pair decisions.
        """
        events = pair.setdefault('realizedEvents', [])
        if not events:
            return realized
        fills = sorted([x for x in (self.state.get('fills') or []) if x.get('live') and x.get('actual')], key=lambda x: int(x.get('t') or 0))
        if not fills:
            return realized
        used = set()
        for ev in events:
            for key in ev.get('fillKeys') or []:
                used.add(key)
        for ev in events:
            if ev.get('corrected'):
                continue
            symbol = ev.get('symbol')
            side_sign = 1 if float(ev.get('positionSign') or 1) > 0 else -1
            want_side = 'sell' if side_sign > 0 else 'buy'
            event_t = int(ev.get('t') or 0)
            event_qty = abs(float(ev.get('qty') or 0))
            if not symbol or not event_t or event_qty <= 0:
                ev['corrected'] = True
                continue
            candidates = []
            for fill in fills:
                key = self.live_fill_key(fill)
                if key in used:
                    continue
                if fill.get('symbol') != symbol or fill.get('side') != want_side:
                    continue
                ft = int(fill.get('t') or 0)
                # Quantity detection normally occurs seconds after execution. Permit
                # slight clock/order skew but do not match unrelated old fills.
                if ft < event_t - 25000 or ft > event_t + 5000:
                    continue
                qty = float(fill.get('qty') or 0)
                price = float(fill.get('price') or 0)
                if qty > 0 and price > 0:
                    candidates.append((ft, key, qty, price, fill))
            if not candidates:
                continue
            selected = []
            total_qty = 0.0
            for row in candidates:
                if total_qty < event_qty * 0.985:
                    selected.append(row)
                    total_qty += row[2]
                if total_qty >= event_qty * 0.985:
                    break
            if total_qty < event_qty * 0.90 or total_qty > event_qty * 1.12:
                continue
            entry = float(ev.get('entry') or 0)
            if entry <= 0:
                continue
            exact = sum((price - entry) * side_sign * qty for _t, _key, qty, price, _fill in selected)
            estimated = float(ev.get('estimatedPnl') or 0.0)
            correction = exact - estimated
            realized += correction
            actual_fee_cost = sum(float(fill.get('fee') or 0.0) for _t, _key, _qty, _price, fill in selected)
            estimated_fee = float(ev.get('estimatedFeeUsd') or 0.0)
            pair['estCostsUsd'] = float(pair.get('estCostsUsd') or 0.0) + actual_fee_cost - estimated_fee
            keys = [key for _t, key, _qty, _price, _fill in selected]
            used.update(keys)
            ev.update({'corrected': True, 'exactPnlUsd': exact, 'fillCorrectionUsd': correction,
                       'actualFeeCostUsd': actual_fee_cost, 'fillKeys': keys, 'correctedAt': now_ms()})
        return realized

    def live_spread_metrics(self, pair, account):
        legs = {}
        current_total = 0.0
        gross = 0.0
        for role in ('long', 'short'):
            symbol = pair.get(role)
            pos, qty = self.live_qty_pos(account, symbol) if symbol else (None, 0.0)
            mark = self.mark(symbol) or float((pos or {}).get('mark') or (pos or {}).get('entry') or 0)
            entry = float((pos or {}).get('entry') or mark or 0)
            pnl = (mark - entry) * qty if qty and mark and entry else 0.0
            legs[role] = {'symbol': symbol, 'pos': pos, 'qty': qty, 'mark': mark, 'entry': entry, 'pnl': pnl}
            current_total += pnl
            gross += abs(qty) * mark if mark else 0.0

        # Position quantities can be reduced before the final close (half de-risk,
        # partial passive fill, rescue fill). Exchange position PnL only describes
        # the remaining quantity, so carry an estimated realized component forward.
        # Without this, a pair that was de-risked after moving against us appears
        # artificially healthy and can miss the correct emergency/profit decision.
        progress = pair.setdefault('qtyProgress', {})
        realized = float(pair.get('realizedPnlUsd') or 0.0)
        # Legacy/recovered pairs may already have been half-de-risked before
        # qtyProgress existed. Seed the baseline from the original entry/hedge
        # quantities when available so the earlier reduced portion is not treated
        # as flat profit. This remains an estimate at current mark, but it is far
        # safer than ignoring a realized loss entirely.
        if not pair.get('realizedBackfilled') and abs(realized) < 1e-9:
            backfilled = False
            for role, leg in legs.items():
                symbol = leg.get('symbol')
                original = 0.0
                if symbol and symbol == pair.get('first'):
                    original = abs(float(pair.get('entryQty') or 0)) * float(pair.get('firstSide') or (1 if role == 'long' else -1))
                elif symbol:
                    original = abs(float(pair.get('hedgeQty') or 0)) * (1.0 if role == 'long' else -1.0)
                qty = float(leg.get('qty') or 0)
                if original and (role not in progress or abs(float(progress.get(role) or 0)) < abs(original) * 0.999):
                    if abs(qty) < abs(original) * 0.999 and abs(float(progress.get(role) or qty) or qty) <= abs(qty) * 1.001:
                        progress[role] = original
                        backfilled = True
                    elif role not in progress:
                        progress[role] = qty
            if backfilled:
                pair['realizedBackfilled'] = True
        for role, leg in legs.items():
            qty = float(leg.get('qty') or 0)
            if role not in progress:
                progress[role] = qty
                continue
            prev = float(progress.get(role) or 0)
            same_side = (prev > 0 and qty > 0) or (prev < 0 and qty < 0) or not qty
            if same_side and abs(qty) < abs(prev) * 0.999:
                closed_signed = prev - qty
                mark = float(leg.get('mark') or 0)
                entry = float(leg.get('entry') or 0)
                if mark and entry:
                    estimated = (mark - entry) * closed_signed
                    realized += estimated
                    # Passive ALO exits are maker/zero-fee in Growth Mode, but once a
                    # leg enters the rescue ladder its fill is normally taker. Add that
                    # conditional close fee when the reduction is first observed so
                    # displayed/trigger net means both entry and exit cost, not only the
                    # originally planned passive path. Exact fill correction later
                    # replaces this estimate with the actual fee and execution price.
                    symbol = leg.get('symbol')
                    side_key = f'{symbol}:{1 if prev > 0 else -1}'
                    pending_fees = pair.setdefault('pendingReductionFees', {})
                    estimated_fee = float(pending_fees.pop(role, 0.0) or 0.0)
                    if symbol and side_key in ((pair.get('rescueLadder') or {}) if isinstance(pair.get('rescueLadder') or {}, dict) else {}):
                        rescue_fee = abs(closed_signed) * mark * self.taker_fee_bps(symbol) / 10000.0
                        estimated_fee += rescue_fee
                        pair['estCostsUsd'] = float(pair.get('estCostsUsd') or 0) + rescue_fee
                    pair.setdefault('realizedEvents', []).append({
                        't': now_ms(), 'role': role, 'symbol': symbol, 'positionSign': 1 if prev > 0 else -1,
                        'qty': abs(closed_signed), 'signedQty': closed_signed, 'entry': entry, 'mark': mark,
                        'estimatedPnl': estimated, 'estimatedFeeUsd': estimated_fee,
                    })
                    pair['realizedEvents'] = pair['realizedEvents'][-40:]
                progress[role] = qty
            elif not same_side or abs(qty) > abs(prev) * 1.001:
                progress[role] = qty
        realized = self.live_spread_correct_realized_events(pair, realized)
        pair['realizedPnlUsd'] = realized
        total = current_total + realized
        return legs, total, gross

    @staticmethod
    def spread_close_qty(qty, inc):
        qty = abs(float(qty or 0))
        if qty <= 0:
            return 0.0
        rounded = PaperEngine.round_qty(qty, inc)
        # Positions are already exchange-sized. If binary/rounding leaves a dust increment,
        # use the exact position quantity rather than leaving the pair almost-but-not-quite flat.
        if rounded < qty * 0.999:
            return qty
        return rounded

    async def live_spread_cancel_entry(self, pair):
        if pair.get('entryOrderId') and pair.get('first'):
            await self.cancel_live_mm_order(pair.get('first'), pair.get('entryOrderId'))
        pair['entryOrderId'] = None

    def live_spread_journal(self, st, event, pair=None, details=None):
        """Compact structured decision journal for future replay/parameter comparison."""
        try:
            symbols = []
            if pair:
                symbols.extend(x for x in (pair.get('long'), pair.get('short'), pair.get('first')) if x)
            market_snap = {}
            for symbol in list(dict.fromkeys(symbols)):
                bid, ask = self.best(symbol)
                meta = self.market(symbol).get('meta') or {}
                pa = meta.get('priceAction') or {}
                market_snap[symbol] = {
                    'mark': self.mark(symbol),
                    'bid': bid[0] if bid else None,
                    'ask': ask[0] if ask else None,
                    'depth5Usd': self.live_book_depth_usd(symbol),
                    'volBps': self.short_volatility_bps(symbol),
                    'ret15mPct': pa.get('ret15mPct'), 'ret1hPct': pa.get('ret1hPct'),
                    'ret4hPct': pa.get('ret4hPct'), 'ret24hPct': pa.get('ret24hPct'),
                }
            row = {
                't': now_ms(), 'event': str(event), 'pairId': pair.get('pairId') if pair else None,
                'long': pair.get('long') if pair else None, 'short': pair.get('short') if pair else None,
                'market': market_snap, 'details': details or {},
            }
            rows = list(st.setdefault('decisionJournal', []))
            rows.append(row)
            st['decisionJournal'] = rows[-250:]
        except Exception:
            pass

    async def live_spread_place_entry(self, st, pair, choice, target_usd):
        first = choice['first']
        first_side = 1 if first == choice.get('long') else -1
        price, qty = self.live_price_qty(first, first_side, target_usd, reducing=False)
        meta = self.market(first).get('meta') or {}
        if not price or not qty or qty * price < float(meta.get('minNotional') or 0):
            st['cooldownUntil'] = time.time() + 120
            self.log('info', f'LIVE SPREAD could not build a valid passive entry for {first}')
            return False
        try:
            await self.ensure_live_leverage(choice['long'])
            await self.ensure_live_leverage(choice['short'])
            res = await self.live_trader.place_limit(first, first_side > 0, qty, price, reduce_only=False, tif='ALO')
            statuses = json.dumps(res.get('statuses') or []).lower()
            if 'rejected' in statuses or 'cancelled' in statuses:
                st['cooldownUntil'] = time.time() + 90
                self.log('info', f'LIVE SPREAD passive first leg was not accepted for {first}; waiting')
                return False
            pair.update({
                'phase': 'entry', 'long': choice['long'], 'short': choice['short'], 'first': first,
                'firstSide': first_side, 'targetUsd': target_usd, 'entryOrderId': self.live_resting_oid(res),
                'entryPrice': price, 'entryQty': qty, 'entryStartedAt': now_ms(), 'entryLastActionAt': now_ms(),
                'entryRepriceCount': 0, 'entryVolumeRecorded': False, 'scoreDiff': choice.get('scoreDiff'),
            })
            regime_note = f'; regime {choice.get("regimeMode") or "momentum"} z {float(choice.get("spreadZScore") or 0):.1f} mr {float(choice.get("meanReversion") or 0):.2f}'
            self.log('trade', f'LIVE SPREAD passive first leg {"long" if first_side > 0 else "short"} {first} {qty:.8f} @ {price:.8f}; hedge will be {choice["short"] if first == choice["long"] else choice["long"]}' + regime_note)
            self.live_spread_journal(st, 'entry-order', pair, {'choice': {k: choice.get(k) for k in ('quality','scoreDiff','regimeMode','correlation','spreadZScore','betaZscore','meanReversion','volRatio','volExpansion','structuralBreak','expectedEvidenceZ','expectedEvidenceSamples','conditionalReversionMeanZ','conditionalContinuationMeanZ','residualBetaGap','betaStable')}, 'targetUsd': target_usd, 'qty': qty, 'price': price, 'economics': pair.get('economics') or {}})
            self.mark_dirty()
            return True
        except Exception as e:
            self.execution_error('Live spread entry failed: ' + str(e))
            st['cooldownUntil'] = time.time() + 120
            return False

    def live_spread_margin_risk(self, pair, legs, account):
        """Conservative individual-leg margin stress estimate.

        BULK account snapshots do not expose exact liquidation prices. Use leverage-
        based adverse-distance proxies plus portfolio initial-margin utilization as a
        safety layer. This is intentionally conservative because pair-level net can
        look small while one leg is large and directionally liquidated.
        """
        equity = float((account or {}).get('equity') or 0)
        total_initial_margin = 0.0
        worst_ratio = 0.0
        severe_ratio = 0.0
        causes = []
        for role in ('long', 'short'):
            leg = legs.get(role) or {}
            symbol = leg.get('symbol')
            qty = float(leg.get('qty') or 0)
            mark = float(leg.get('mark') or 0)
            entry = float(leg.get('entry') or 0)
            if not symbol or not qty or not mark or not entry:
                continue
            pos = leg.get('pos') or {}
            lev = max(1.0, float(pos.get('leverage') or self.config.get('liveLeverage', 1) or 1))
            notional = abs(qty) * mark
            total_initial_margin += notional / lev
            adverse_pct = ((entry - mark) / entry * 100.0) if qty > 0 else ((mark - entry) / entry * 100.0)
            adverse_pct = max(0.0, adverse_pct)
            approx_liquidation_pct = 100.0 / lev
            stress_ratio = adverse_pct / max(0.1, approx_liquidation_pct * 0.55)
            severe = adverse_pct / max(0.1, approx_liquidation_pct * 0.75)
            worst_ratio = max(worst_ratio, stress_ratio)
            severe_ratio = max(severe_ratio, severe)
            if severe >= 1.0:
                causes.append(f'{symbol} adverse move near estimated liquidation distance')
            elif stress_ratio >= 1.0:
                causes.append(f'{symbol} margin stress')
        margin_util = total_initial_margin / equity if equity > 0 else 0.0
        level2 = bool(worst_ratio >= 1.0 or margin_util >= 0.55)
        level3 = bool(severe_ratio >= 1.0 or margin_util >= 0.78)
        if margin_util >= 0.78:
            causes.append(f'portfolio initial margin utilization {margin_util * 100:.0f}%')
        elif margin_util >= 0.55:
            causes.append(f'portfolio margin utilization {margin_util * 100:.0f}%')
        return {'level2': level2, 'level3': level3, 'marginUtilization': margin_util,
                'stressRatio': worst_ratio, 'severeRatio': severe_ratio, 'cause': ' + '.join(causes)}

    def live_spread_risk_metrics(self, pair):
        long_s, short_s = pair.get('long'), pair.get('short')
        target = float(pair.get('targetUsd') or self.config.get('liveMmOrderUsd', 100) or 100)
        max_vol = float(self.config.get('maxVolatilityBps', 45) or 45)
        vols = {s: self.short_volatility_bps(s) for s in (long_s, short_s) if s}
        vol_spike = bool(max_vol > 0 and any(v > max_vol for v in vols.values()))
        extreme_vol = bool(max_vol > 0 and any(v > max_vol * 1.8 for v in vols.values()))
        pa_l = (self.market(long_s).get('meta') or {}).get('priceAction') or {}
        pa_s = (self.market(short_s).get('meta') or {}).get('priceAction') or {}
        ret_long = float(pa_l.get('ret15mPct') or 0)
        ret_short = float(pa_s.get('ret15mPct') or 0)
        spread_move_bps = (ret_long - ret_short) * 100.0
        # Only adverse separation is danger. If the long leg is outperforming the
        # short leg, the pair is moving in its profitable direction even though the
        # raw legs are diverging; treating that as risk needlessly de-risks winners.
        divergence_bps = max(0.0, -spread_move_bps)
        abs_divergence_bps = abs(spread_move_bps)
        depths = {s: self.live_book_depth_usd(s) for s in (long_s, short_s) if s}
        thin_mult = float(self.config.get('liveSpreadThinDepthMult', 2.0) or 2.0)
        thin_books = bool(target > 0 and any(0 < d < target * thin_mult for d in depths.values()))
        div_t = float(self.config.get('liveSpreadDivergenceBps', 35) or 35)
        extreme_div_t = float(self.config.get('liveSpreadExtremeDivergenceBps', 80) or 80)
        metrics = self.pair_spread_metrics(long_s, short_s) if long_s and short_s else {}
        structural_break = bool(metrics.get('structuralBreak'))
        definition = str(pair.get('pairDefinition') or '')
        first_symbol = definition.split('/')[0] if '/' in definition else long_s
        orient = 1.0 if long_s == first_symbol else -1.0
        z_now = float(metrics.get('betaZscore') if metrics.get('betaZscore') is not None else metrics.get('zscore') or 0.0)
        spread_stats_ready = bool(metrics.get('enoughData'))
        invalid_zero_data_entry = (spread_stats_ready and pair.get('entrySpreadDataReady') in (None, False, 'rebased-after-hydration') and int(pair.get('expectedEvidenceSamples') or 0) == 0
                                   and not bool(pair.get('betaStable', True)) and float(pair.get('spreadZScore') or 0.0) == 0.0)
        if spread_stats_ready and (pair.get('spreadModelVersion') != 2 or invalid_zero_data_entry):
            # Pre-upgrade pairs stored a raw or legacy-residual z-score that is not
            # comparable with the current fixed rolling-beta spread. A pair opened
            # before scan hydration has an equally invalid zero baseline. Rebase once
            # instead of manufacturing a large artificial adverse move after deploy.
            pair['spreadZScore'] = z_now
            pair['spreadModelVersion'] = 2
            if invalid_zero_data_entry:
                pair['entrySpreadDataReady'] = 'rebased-after-hydration'
        z_entry = float(pair.get('spreadZScore') if pair.get('spreadZScore') is not None else z_now)
        position_orient = 1.0 if long_s == first_symbol else -1.0
        # Risk is adverse movement since entry, not the absolute z-score. A
        # mean-reversion pair is intentionally entered at an extreme z-score, and a
        # momentum pullback is intentionally entered cheap; treating that starting
        # location itself as adverse would trigger false protection immediately.
        adverse_beta_z = max(0.0, -position_orient * (z_now - z_entry)) if spread_stats_ready else 0.0
        regime = str(pair.get('regimeMode') or '')
        evidence_mean = float(metrics.get('conditionalReversionMeanZ') or 0.0) if regime == 'mean-reversion' else float(metrics.get('conditionalContinuationMeanZ') or 0.0)
        evidence_samples = int(metrics.get('conditionalReversionSamples') or 0) if regime == 'mean-reversion' else int(metrics.get('conditionalContinuationSamples') or 0)
        beta_unstable = spread_stats_ready and bool(metrics.get('longEnoughData')) and not bool(metrics.get('betaStable', True))
        hypothesis_invalid = spread_stats_ready and bool(evidence_samples >= 6 and evidence_mean <= -0.10)
        spread_failure = adverse_beta_z >= 1.5 and (structural_break or beta_unstable or hypothesis_invalid)
        spread_disaster = adverse_beta_z >= 2.4 and (structural_break or (hypothesis_invalid and evidence_mean <= -0.25))
        level2 = divergence_bps >= div_t or thin_books or spread_failure
        extreme_divergence = divergence_bps >= extreme_div_t
        # A market-wide volatility spike alone is not proof that the hedge has failed.
        # Flatten immediately only for true spread failure (extreme divergence),
        # structural failure with adverse beta-adjusted spread movement, or extreme
        # volatility combined with a thin book where the hedge can become unreliable.
        level3 = extreme_divergence or spread_disaster or (extreme_vol and thin_books)
        causes = []
        if structural_break:
            causes.append(f'structural spread break z{float(metrics.get("structuralBreakZ") or 0):.1f}')
        if beta_unstable:
            causes.append(f'unstable beta change {float(metrics.get("betaChange") or 0):.1f}')
        if hypothesis_invalid:
            causes.append(f'{regime or "spread"} hypothesis invalid')
        if adverse_beta_z >= 2.0:
            causes.append(f'adverse beta-adjusted spread z{adverse_beta_z:.1f}')
        if extreme_divergence:
            causes.append(f'divergence {divergence_bps:.0f}bps')
        if extreme_vol and thin_books:
            causes.append('extreme volatility with thin books')
        elif extreme_vol:
            causes.append('extreme volatility')
        return {'volSpike': vol_spike, 'extremeVol': extreme_vol, 'extremeDivergence': extreme_divergence,
                'divergenceBps': divergence_bps, 'absDivergenceBps': abs_divergence_bps,
                'spreadMoveBps': spread_move_bps, 'thinBooks': thin_books, 'depths': depths,
                'level2': level2, 'level3': level3, 'cause': ' + '.join(causes)}

    def live_spread_pair_calibration(self, pair):
        """Bounded pair-specific risk calibration from realized closed-pair outcomes."""
        try:
            wanted = str(pair.get('pairDefinition') or '')
            rows = []
            for row in ((self.live_spread_state().get('closedPairs') or []) if hasattr(self, 'live_spread_state') else []):
                if str(row.get('pairDefinition') or '') != wanted:
                    continue
                rows.append(float(row.get('actualNetUsd') if row.get('actualNetUsd') is not None else row.get('netUsd') or 0))
            rows = rows[-12:]
            if len(rows) < 3:
                return {'count': len(rows), 'riskMult': 1.0, 'tpMult': 1.0, 'avgNet': 0.0, 'lossRate': 0.0}
            losses = [x for x in rows if x < 0]
            wins = [x for x in rows if x >= 0]
            avg = sum(rows) / len(rows)
            loss_rate = len(losses) / len(rows)
            tail = sum(1 for x in losses if x <= -2.0) / len(rows)
            risk_mult = 1.0
            tp_mult = 1.0
            if avg < 0 and loss_rate >= 0.45:
                risk_mult = 0.78
                tp_mult = 0.92
            if tail >= 0.25:
                risk_mult = min(risk_mult, 0.65)
                tp_mult = min(tp_mult, 0.88)
            if avg > 0 and len(wins) / len(rows) >= 0.67:
                tp_mult = 1.05
            return {'count': len(rows), 'riskMult': risk_mult, 'tpMult': tp_mult, 'avgNet': avg, 'lossRate': loss_rate}
        except Exception:
            return {'count': 0, 'riskMult': 1.0, 'tpMult': 1.0, 'avgNet': 0.0, 'lossRate': 0.0}

    def live_spread_horizon_move_usd(self, pair, hours=2.0):
        target = float(pair.get('targetUsd') or self.config.get('liveMmOrderUsd', 100) or 100)
        vol = float(pair.get('betaSpreadVolBps') or pair.get('spreadVolBps') or 0)
        if vol <= 0 and pair.get('long') and pair.get('short'):
            vol = self.pair_spread_vol_bps(pair.get('long'), pair.get('short'))
        return target * max(1.0, vol) * math.sqrt(max(0.5, float(hours or 1.0))) / 10000.0

    def live_spread_dynamic_take_profit(self, pair):
        base = max(0.01, float(self.config.get('liveSpreadTakeProfitUsd', 2.0) or 2.0))
        max_hold = max(0.5, float(self.config.get('liveSpreadMaxHoldHours', 2.0) or 2.0))
        move = self.live_spread_horizon_move_usd(pair, max_hold)
        # Do not lower the user's configured TP in quiet markets. In unstable/high
        # spread-volatility conditions, allow a somewhat larger winner because the
        # pair can actually travel that far within the normal holding horizon.
        raw = max(base, move * 0.45)
        cal = self.live_spread_pair_calibration(pair)
        raw *= float(cal.get('tpMult') or 1.0)
        # Very small user-configured scalping targets are intentional; do not
        # inflate them merely because the volatility model thinks a larger move is
        # possible. Dynamic upward scaling applies to normal dollar-sized targets.
        if base < 0.5:
            return base
        return max(base, min(max(base * 1.8, base + 0.75), raw))

    def live_spread_dynamic_max_loss(self, pair, risk, base_loss):
        configured = max(1.0, float(base_loss or 1.0))
        max_hold = max(0.5, float(self.config.get('liveSpreadMaxHoldHours', 2.0) or 2.0))
        move = self.live_spread_horizon_move_usd(pair, max_hold)
        # Volatility-scaled loss destruction control: quiet/low-quality pairs should
        # not be allowed to lose the full fixed disaster budget, while genuinely
        # volatile high-correlation pairs retain enough room to avoid pure noise exits.
        base = min(configured, max(1.5, move * 0.85)) if move > 0 else configured
        mult = 1.0
        if risk.get('thinBooks'):
            mult = 0.55
        elif risk.get('level2'):
            mult = 0.70
        if risk.get('volSpike') and not risk.get('level2') and float(pair.get('correlation') or 0) >= 0.75:
            mult = 1.25
        if risk.get('level3'):
            mult = min(mult, 0.45)
        mult *= float(self.live_spread_pair_calibration(pair).get('riskMult') or 1.0)
        return max(1.0, min(configured * 1.25, base * mult))

    def live_spread_mark_calm_cooldown(self, st):
        calm = self.live_spread_calm_cooldown_minutes()
        st['volCooldownStartedAt'] = time.time()
        st['volCooldownUntil'] = time.time() + calm * 60

    async def live_spread_flatten_now(self, st, pair, account, reason):
        legs, _, _ = self.live_spread_metrics(pair, account)
        for role, leg in legs.items():
            if leg.get('symbol') and abs(float(leg.get('qty') or 0)) > 0:
                await self.live_spread_rescue_close(leg['symbol'], leg['qty'], reason, st, pair)
        pair.update({'phase': 'closing', 'closeReason': reason, 'closeStartedAt': now_ms(), 'closeQty': {}, 'closeVolumeRecorded': {}, 'forcedMarketClose': True})
        self.live_spread_journal(st, 'flatten-now', pair, {'reason': reason, 'legs': {r: {'symbol': l.get('symbol'), 'qty': l.get('qty'), 'entry': l.get('entry'), 'mark': l.get('mark')} for r, l in legs.items()}})
        self.live_spread_mark_calm_cooldown(st)
        self.mark_dirty()

    async def live_spread_derisk_half(self, st, pair, legs, reason):
        if pair.get('deRisked'):
            return
        pair['deRisked'] = True
        pair['deRiskedAt'] = now_ms()
        acted = False
        for role, leg in legs.items():
            symbol = leg.get('symbol')
            qty = float(leg.get('qty') or 0)
            if not symbol or not qty:
                continue
            meta = self.market(symbol).get('meta') or {}
            q = self.round_qty(abs(qty) * 0.5, meta.get('sizeIncrement'))
            if q <= 0 or q >= abs(qty) * 0.75:
                continue
            try:
                await self.live_trader.place_market(symbol, qty < 0, q, reduce_only=True, slippage_bps=float(self.config.get('liveSpreadEmergencySlippageBps', 35)))
                acted = True
                mark = float(leg.get('mark') or 0)
                if mark and q:
                    expected_fee = q * mark * self.taker_fee_bps(symbol) / 10000.0
                    pair['estCostsUsd'] = float(pair.get('estCostsUsd') or 0) + expected_fee
                    pair.setdefault('pendingReductionFees', {})[role] = float(pair.setdefault('pendingReductionFees', {}).get(role) or 0) + expected_fee
                self.log('risk', f'LIVE SPREAD risk reduction: closed half of {symbol} ({reason})')
            except Exception as e:
                self.execution_error('Live spread half-risk reduction failed: ' + str(e))
        if acted:
            self.live_spread_journal(st, 'half-derisk', pair, {'reason': reason, 'legs': {r: {'symbol': l.get('symbol'), 'qty': l.get('qty'), 'entry': l.get('entry'), 'mark': l.get('mark')} for r, l in (legs or {}).items()}})
            self.live_spread_mark_calm_cooldown(st)

    @staticmethod
    def live_spread_profit_close_reason(reason):
        r = str(reason or '').lower()
        return r.startswith('take-profit') or r.startswith('mfe giveback') or r.startswith('volatility positive') or r.startswith('time stop') or r.startswith('invalidation breakeven')

    def live_spread_exit_buffer_usd(self):
        try:
            return max(0.0, float(self.config.get('liveSpreadExitBufferUsd', 0.15) or 0.0))
        except Exception:
            return 0.15

    def live_spread_required_profit_close_net(self, pair, legs):
        """Minimum projected net needed before a passive profit close is worth starting.

        Once one exit leg fills, the other is briefly naked. A $0.20 trigger is
        therefore not reliably positive after one possible taker rescue plus a few
        basis points of adverse movement. Scale the cushion to the actual leg size
        and fee tier instead of pretending tiny positive marks are locked profit.
        """
        base = self.live_spread_exit_buffer_usd()
        worst_leg = 0.0
        concurrent_cost = 0.0
        concurrent = bool(self.config.get('liveSpreadConcurrentCloseEnabled', True))
        concurrent_bps = max(0.5, float(self.config.get('liveSpreadConcurrentCloseRiskBps', 2.0) or 2.0))
        for leg in (legs or {}).values():
            symbol = leg.get('symbol')
            qty = abs(float(leg.get('qty') or 0))
            mark = float(leg.get('mark') or 0)
            if symbol and qty and mark:
                notional = qty * mark
                fee = notional * self.taker_fee_bps(symbol) / 10000.0
                adverse_bps = max(1.0, float(self.config.get('liveSpreadCloseRiskBps', 3.0) or 3.0))
                adverse = notional * adverse_bps / 10000.0
                worst_leg = max(worst_leg, fee + adverse)
                concurrent_cost += notional * (self.taker_fee_bps(symbol) + concurrent_bps) / 10000.0
        return base + (concurrent_cost if concurrent else worst_leg)

    @staticmethod
    def live_spread_projected_close_net(pair, legs, close_prices):
        total = float(pair.get('realizedPnlUsd') or 0) - float(pair.get('estCostsUsd') or 0)
        for role in ('long', 'short'):
            leg = legs.get(role) or {}
            qty = float(leg.get('qty') or 0)
            entry = float(leg.get('entry') or 0)
            price = float((close_prices or {}).get(role) or leg.get('mark') or 0)
            if qty and entry and price:
                total += (price - entry) * qty
        return total

    def live_spread_record_closed(self, st, pair):
        rows = list(st.setdefault('closedPairs', []))
        opened = int(pair.get('openedAt') or pair.get('entryStartedAt') or now_ms())
        try:
            net = float(pair.get('lastNetUsd'))
        except Exception:
            net = 0.0
        row = {
            'pairId': pair.get('pairId'), 'long': pair.get('long'), 'short': pair.get('short'),
            'closeTime': now_ms(), 'holdMin': max(0.0, (now_ms() - opened) / 60000.0),
            'netUsd': net, 'reason': pair.get('closeReason') or 'pair close',
            'pairDefinition': pair.get('pairDefinition'), 'regimeMode': pair.get('regimeMode'),
            'spreadZScore': pair.get('spreadZScore'), 'meanReversion': pair.get('meanReversion'),
        }
        rows.append(row)
        self.live_spread_stats_add(self.live_spread_stats(st), row)
        # Keep recent rows bounded for display/debugging; cumulative stats above remain all-time.
        st['closedPairs'] = rows[-50:]

    def live_spread_emergency_ladder_price(self, symbol, buy_close, step=0):
        bid, ask = self.best(symbol)
        mark = self.mark(symbol) or (bid[0] if bid else 0) or (ask[0] if ask else 0)
        if not mark:
            return None
        cap = max(1.0, float(self.config.get('liveSpreadEmergencySlippageBps', 35) or 35)) / 10000.0
        frac = 0.35 if step <= 0 else 0.80
        if buy_close:
            touch = ask[0] if ask else mark * (1 + cap * frac)
            if step <= 0:
                return min(touch, mark * (1 + cap * frac))
            return min(max(touch, mark * (1 + cap * 0.35)), mark * (1 + cap * 0.80))
        touch = bid[0] if bid else mark * (1 - cap * frac)
        if step <= 0:
            return max(touch, mark * (1 - cap * frac))
        return max(min(touch, mark * (1 - cap * 0.35)), mark * (1 - cap * 0.80))

    async def live_spread_cancel_rescue_ladders(self, pair):
        ladder = (pair or {}).get('rescueLadder') or {}
        for key, row in list(ladder.items()):
            symbol = str(key).split(':', 1)[0]
            oid = row.get('orderId')
            if oid:
                await self.cancel_live_mm_order(symbol, oid)
        if pair is not None:
            pair['rescueLadder'] = {}

    async def live_spread_rescue_close(self, symbol, qty, reason, st, pair=None, maker_unknown=False):
        qty = float(qty or 0)
        if not symbol or not qty:
            return False
        key = f'{symbol}:{1 if qty > 0 else -1}'
        ladder = (pair or {}).setdefault('rescueLadder', {}) if pair is not None else {}
        row = ladder.get(key) or {}
        now = now_ms()
        step_delay = max(1.0, float(self.config.get('liveSpreadEmergencyLadderSec', 5.0) or 5.0)) * 1000
        started = int(row.get('startedAt') or 0)
        step = int(row.get('step') or 0)

        # First try a capped aggressive limit at/inside the visible book. If it
        # does not fill, cancel and step deeper. Market is only the final fallback,
        # which avoids selling the exact bottom/top of a one-print thin-book wick.
        if row and step < 2 and started and now - started < step_delay:
            return True
        if row and row.get('orderId'):
            await self.cancel_live_mm_order(symbol, row.get('orderId'))
        next_step = step + 1 if row else 0
        buy_close = qty < 0
        try:
            if next_step >= 2:
                if row.get('marketSentAt') and now - int(row.get('marketSentAt') or 0) < 10000:
                    return True
                await self.live_trader.place_market(symbol, buy_close, abs(qty), reduce_only=True, slippage_bps=float(self.config.get('liveSpreadEmergencySlippageBps', 35)))
                ladder[key] = {'step': 2, 'startedAt': now, 'marketSentAt': now}
                if pair is not None:
                    pair['forcedMarketClose'] = True
                self.log('risk', f'LIVE SPREAD final capped market rescue close {symbol}: {reason}')
                return True
            price = self.live_spread_emergency_ladder_price(symbol, buy_close, next_step)
            if not price:
                raise RuntimeError('no usable emergency ladder price')
            res = await self.live_trader.place_limit(symbol, buy_close, abs(qty), price, reduce_only=True, tif='GTC')
            statuses = json.dumps(res.get('statuses') or []).lower()
            if 'rejected' in statuses or 'cancelled' in statuses:
                raise RuntimeError('ladder close rejected: ' + statuses[:160])
            ladder[key] = {'step': next_step, 'startedAt': now, 'orderId': self.live_resting_oid(res), 'price': price}
            if pair is not None:
                pair['forcedMarketClose'] = True
            self.log('risk', f'LIVE SPREAD emergency ladder close step {next_step + 1}/3 {symbol} @ {price:.8f}: {reason}')
            return True
        except Exception as e:
            self.execution_error('Live spread rescue close failed: ' + str(e))
            return False

    def live_spread_aggressive_close_price(self, symbol, buy_close):
        bid, ask = self.best(symbol)
        mark = self.mark(symbol) or (bid[0] if bid else 0) or (ask[0] if ask else 0)
        if not mark:
            return None
        cap_bps = max(1.0, float(self.config.get('liveSpreadConcurrentCloseSlippageBps', 8.0) or 8.0))
        cap = cap_bps / 10000.0
        if buy_close:
            touch = ask[0] if ask else mark * (1 + cap)
            return min(touch * 1.0001, mark * (1 + cap))
        touch = bid[0] if bid else mark * (1 - cap)
        return max(touch * 0.9999, mark * (1 - cap))

    async def live_spread_begin_close(self, st, pair, account, open_orders, reason):
        if pair.get('phase') == 'closing':
            return False
        lv = self.live_state()
        legs, _, _ = self.live_spread_metrics(pair, account)
        close_qty = {}
        close_prices = {}
        close_sides = {}
        concurrent_close = False
        for role in ('long', 'short'):
            leg = legs[role]
            symbol = leg.get('symbol')
            qty = float(leg.get('qty') or 0)
            if not symbol or not qty:
                continue
            meta = self.market(symbol).get('meta') or {}
            q = self.spread_close_qty(qty, meta.get('sizeIncrement'))
            if q <= 0:
                continue
            buy = qty < 0
            concurrent_close = bool(self.live_spread_profit_close_reason(reason) and self.config.get('liveSpreadConcurrentCloseEnabled', True))
            price = self.live_spread_aggressive_close_price(symbol, buy) if concurrent_close else self.dynamic_passive_price(symbol, 1 if buy else -1, reducing=True)
            if price:
                tick = float(meta.get('tickSize') or 0)
                if tick > 0:
                    if concurrent_close:
                        # Aggressive closes must not lose their crossing edge to tick
                        # rounding: buy limits round up, sell limits round down.
                        price = math.ceil(price / tick) * tick if buy else math.floor(price / tick) * tick
                    else:
                        price = math.floor(price / tick) * tick if buy else math.ceil(price / tick) * tick
                close_qty[role] = q
                close_prices[role] = price
                close_sides[role] = buy

        # Profit-taking exits must still be profitable at the actual executable exit
        # prices, not merely at the oracle/mark price. If the edge has already
        # faded, do not enter the closing phase at all.
        if self.live_spread_profit_close_reason(reason):
            projected = self.live_spread_projected_close_net(pair, legs, close_prices)
            required = self.live_spread_required_profit_close_net(pair, legs)
            if projected < required:
                retry_ms = max(10.0, float(self.config.get('liveSpreadProfitRetrySec', 60.0) or 60.0)) * 1000.0
                pair['profitExitBlockedUntil'] = now_ms() + int(retry_ms)
                self.log('info', f'LIVE SPREAD profit exit skipped for {pair.get("long")} / {pair.get("short")}: projected net ${projected:.2f} below locked-profit buffer ${required:.2f}')
                self.mark_dirty()
                return False

        # Keep exchange-native catastrophe stops active while the passive close is
        # working. They are reduce-only like the normal close orders, so they cannot
        # over-close the account; removing them repeatedly during retryable profit
        # exits left the pair unprotected and caused needless stop-order churn.
        close_ids = {}
        for role in ('long', 'short'):
            leg = legs[role]
            symbol = leg.get('symbol')
            q = close_qty.get(role) or 0
            price = close_prices.get(role)
            if not symbol or not q or not price:
                continue
            try:
                tif = 'GTC' if concurrent_close else 'ALO'
                res = await self.live_trader.place_limit(symbol, close_sides[role], q, price, reduce_only=True, tif=tif)
                statuses = json.dumps(res.get('statuses') or []).lower()
                if 'rejected' not in statuses and 'cancelled' not in statuses:
                    close_ids[role] = self.live_resting_oid(res)
                    style = 'concurrent aggressive close' if concurrent_close else 'passive close'
                    self.log('trade', f'LIVE SPREAD {style} {symbol} {q:.8f} @ {price:.8f} ({reason})')
            except Exception as e:
                self.log('error', f'Live spread passive close failed for {symbol}: {e}')
        pair.update({'phase': 'closing', 'closeReason': reason, 'closeStartedAt': now_ms(), 'closeOrderIds': close_ids, 'closeQty': close_qty, 'closePrices': close_prices, 'closeVolumeRecorded': {}, 'forcedMarketClose': False, 'closeMode': 'concurrent' if concurrent_close else 'passive'})
        self.live_spread_journal(st, 'close-trigger', pair, {'reason': reason, 'mode': pair.get('closeMode'), 'netUsd': pair.get('lastNetUsd'), 'closePrices': close_prices, 'legs': {r: {'symbol': l.get('symbol'), 'qty': l.get('qty'), 'entry': l.get('entry'), 'mark': l.get('mark')} for r, l in legs.items()}})
        self.mark_dirty()
        return True

    async def live_spread_finish_if_flat(self, st, pair, legs):
        recorded = pair.setdefault('closeVolumeRecorded', {})
        all_flat = True
        for role in ('long', 'short'):
            leg = legs.get(role) or {}
            if abs(float(leg.get('qty') or 0)) > 0:
                all_flat = False
                continue
            if not recorded.get(role):
                recorded[role] = True
        if not all_flat:
            return False
        await self.live_spread_cancel_rescue_ladders(pair)
        reason = pair.get('closeReason') or 'pair close'
        self.live_spread_journal(st, 'close-complete', pair, {'reason': reason, 'lastNetUsd': pair.get('lastNetUsd')})
        self.live_spread_record_closed(st, pair)
        self.record_roundtrip()
        cooldown = float(self.config.get('liveSpreadCooldownMin', 10)) * 60
        pairs = st.setdefault('pairs', [])
        pair_id = pair.get('pairId')
        pairs[:] = [p for p in pairs if p is not pair and p.get('pairId') != pair_id]
        st['cooldownUntil'] = time.time() + cooldown
        st['lastClose'] = now_ms()
        self.live_spread_sync_root(st)
        self.log('trade', f'LIVE SPREAD round-trip completed: {reason}')
        self.mark_dirty()
        return True

    async def evaluate_live_spread_closing(self, st, pair, account):
        legs, closing_pnl, _ = self.live_spread_metrics(pair, account)
        pair['lastNetUsd'] = closing_pnl - float(pair.get('estCostsUsd') or 0)
        if await self.live_spread_finish_if_flat(st, pair, legs):
            return
        age = (now_ms() - int(pair.get('closeStartedAt') or now_ms())) / 1000
        nonzero = [(r, l) for r, l in legs.items() if l.get('symbol') and abs(float(l.get('qty') or 0)) > 0]
        flat = [(r, l) for r, l in legs.items() if l.get('symbol') and not abs(float(l.get('qty') or 0)) > 0]
        close_qty = pair.get('closeQty') or {}
        fill_started = bool(flat)
        for role, leg in nonzero:
            wanted = float(close_qty.get(role) or 0)
            if wanted and abs(float(leg.get('qty') or 0)) < wanted * 0.999:
                fill_started = True
        profit_close = self.live_spread_profit_close_reason(pair.get('closeReason'))
        if fill_started and not pair.get('firstCloseFillAt'):
            pair['firstCloseFillAt'] = now_ms()

        async def cancel_close_orders():
            for role, leg in nonzero:
                oid = (pair.get('closeOrderIds') or {}).get(role)
                if oid:
                    await self.cancel_live_mm_order(leg['symbol'], oid)

        # A profit-taking close is cancellable until the first fill. If the
        # opportunity fades before either passive exit fills, cancel both exits
        # and keep the hedged pair open instead of forcing a loss.
        if profit_close and not fill_started:
            required = self.live_spread_required_profit_close_net(pair, legs)
            current_net = closing_pnl - float(pair.get('estCostsUsd') or 0)
            if current_net < required:
                await cancel_close_orders()
                pair.update({'phase': 'open', 'closeReason': None, 'closeStartedAt': None, 'closeOrderIds': {}, 'closeQty': {}, 'closePrices': {}, 'closeVolumeRecorded': {}, 'closeAbortedAt': now_ms()})
                self.log('info', f'LIVE SPREAD profit exit cancelled for {pair.get("long")} / {pair.get("short")}: net faded to ${current_net:.2f}; pair remains open')
                self.mark_dirty()
                return

        # Emergency/rescue ladders need repeated management independent of the
        # passive-exit timeout; otherwise the first capped limit could rest too long.
        if pair.get('forcedMarketClose') and nonzero:
            for role, leg in nonzero:
                await self.live_spread_rescue_close(leg['symbol'], leg['qty'], pair.get('closeReason') or 'emergency pair close', st, pair)
            return

        # If one passive exit fills first, do not leave the other leg naked. In
        # calm conditions give that second leg a short maker grace window instead of
        # instantly converting it to taker flow; genuinely risky/divergent markets
        # still rescue quickly. This is one of the main fee reducers for pair exits.
        if flat and nonzero:
            if not pair.get('firstCloseLegFlatAt'):
                pair['firstCloseLegFlatAt'] = now_ms()
            risk = self.live_spread_risk_metrics(pair)
            urgent = bool((not profit_close) or risk.get('level2') or risk.get('level3'))
            if pair.get('closeMode') == 'concurrent':
                grace = 0.75
            else:
                grace = 4.0 if urgent else max(4.0, float(self.config.get('liveSpreadLegCloseGraceSec', 18.0) or 18.0))
            flat_age = (now_ms() - int(pair.get('firstCloseLegFlatAt') or now_ms())) / 1000
            if flat_age < grace:
                reprice_after = max(3.0, float(self.config.get('liveSpreadLegRepriceSec', 8.0) or 8.0))
                if profit_close and not urgent and not pair.get('closeLegRepriced') and flat_age >= reprice_after:
                    pair['closeLegRepriced'] = True
                    for role, leg in nonzero:
                        symbol = leg.get('symbol')
                        qty = float(leg.get('qty') or 0)
                        if not symbol or not qty:
                            continue
                        meta = self.market(symbol).get('meta') or {}
                        q = self.spread_close_qty(qty, meta.get('sizeIncrement'))
                        buy = qty < 0
                        price = self.dynamic_passive_price(symbol, 1 if buy else -1, reducing=True)
                        tick = float(meta.get('tickSize') or 0)
                        if tick > 0 and price:
                            price = math.floor(price / tick) * tick if buy else math.ceil(price / tick) * tick
                        old_price = float((pair.get('closePrices') or {}).get(role) or 0)
                        if not q or not price or (old_price and abs(price - old_price) <= max(tick * 0.5, price * 0.00001)):
                            continue
                        oid = (pair.get('closeOrderIds') or {}).get(role)
                        if oid:
                            await self.cancel_live_mm_order(symbol, oid)
                        try:
                            res = await self.live_trader.place_limit(symbol, buy, q, price, reduce_only=True, tif='ALO')
                            statuses = json.dumps(res.get('statuses') or []).lower()
                            if 'rejected' not in statuses and 'cancelled' not in statuses:
                                pair.setdefault('closeOrderIds', {})[role] = self.live_resting_oid(res)
                                pair.setdefault('closePrices', {})[role] = price
                                pair.setdefault('closeQty', {})[role] = q
                                self.log('trade', f'LIVE SPREAD repriced remaining close leg {symbol} {q:.8f} @ {price:.8f} before taker rescue')
                        except Exception as e:
                            self.log('error', f'Live spread close-leg reprice failed for {symbol}: {e}')
                return
            for role, leg in nonzero:
                oid = (pair.get('closeOrderIds') or {}).get(role)
                if oid:
                    await self.cancel_live_mm_order(leg['symbol'], oid)
                await self.live_spread_rescue_close(leg['symbol'], leg['qty'], 'other hedge leg already closed', st, pair)
            return

        # Profit exits are passive-only unless a fill has already started. If
        # neither leg filled inside the window, cancel and wait for the next
        # profitable opportunity rather than paying taker/slippage into a loss.
        if profit_close and not fill_started and age >= (25.0 if pair.get('closeMode') == 'concurrent' else float(self.config.get('liveSpreadPassiveExitSec', 90))):
            await cancel_close_orders()
            pair.update({'phase': 'open', 'closeReason': None, 'closeStartedAt': None, 'closeOrderIds': {}, 'closeQty': {}, 'closePrices': {}, 'closeVolumeRecorded': {}, 'closeAbortedAt': now_ms()})
            self.log('info', f'LIVE SPREAD passive profit exit expired unfilled for {pair.get("long")} / {pair.get("short")}; pair remains open')
            self.mark_dirty()
            return

        # Manual, emergency, and partially filled exits still use market fallback.
        if age >= (25.0 if pair.get('closeMode') == 'concurrent' else float(self.config.get('liveSpreadPassiveExitSec', 90))):
            for role, leg in nonzero:
                oid = (pair.get('closeOrderIds') or {}).get(role)
                if oid:
                    await self.cancel_live_mm_order(leg['symbol'], oid)
                await self.live_spread_rescue_close(leg['symbol'], leg['qty'], 'passive pair exit expired', st, pair)

    def request_live_spread_close(self, pair_id):
        st = self.live_spread_state()
        wanted = str(pair_id or '')
        for pair in self.live_spread_pairs(st):
            if str(pair.get('pairId') or '') != wanted:
                continue
            if pair.get('phase') == 'closing':
                return True, 'pair is already closing'
            if pair.get('phase') != 'open':
                return False, 'only fully open pairs can be closed as a pair'
            pair['manualCloseRequested'] = True
            pair['manualCloseRequestedAt'] = now_ms()
            self.log('info', f'LIVE SPREAD manual pair close requested: long {pair.get("long")} / short {pair.get("short")}')
            self.mark_dirty()
            return True, 'pair close requested'
        return False, 'open spread pair not found'

    async def evaluate_live_mm(self):
        """Live hedged spread-pair engine with configurable concurrent pair count."""
        lv = self.live_state()
        st = self.live_spread_state()
        if not self.live_ready():
            return
        account = await self.live_account()
        if not account or account.get('error'):
            self.execution_error('Live spread account/API unavailable: ' + ((account or {}).get('error') or 'account unavailable'))
            return
        self.execution_ok()
        open_orders = account.get('openOrders') or []
        pairs = self.live_spread_pairs(st)
        # Remove stale reduce-only disaster stops for symbols that are already flat.
        # They cannot protect anything, and if the symbol is traded again they can
        # otherwise race the new pair at an outdated price.
        for od in open_orders:
            o = self.live_open_order_row(od) or {}
            symbol = o.get('symbol')
            if not symbol or not self.live_protective_orders([od], symbol):
                continue
            _pos, qty = self.live_qty_pos(account, symbol)
            if not qty:
                await self.cancel_live_mm_order(symbol, o.get('orderId') or o.get('oid'))
        known_symbols = set()
        for pair in pairs:
            known_symbols.update(x for x in (pair.get('long'), pair.get('short'), pair.get('first')) if x)
        unknown_live_positions = []
        for p in account.get('positions') or []:
            symbol = p.get('symbol')
            pos, qty = self.live_qty_pos(account, symbol)
            if qty and symbol not in known_symbols:
                unknown_live_positions.append(symbol)
        if not unknown_live_positions and lv.get('lastError') == 'live account has non-pair positions; use a flat dedicated sub-account':
            lv['lastError'] = None

        # Disabling or pausing blocks/cancels new entries, but open pairs are still managed safely.
        manage_entries = bool(self.config.get('liveMmEnabled')) and self.active()
        if not manage_entries:
            for pair in list(pairs):
                if pair.get('phase') == 'entry':
                    await self.live_spread_cancel_entry(pair)
                    pairs.remove(pair)
                elif pair.get('phase') == 'idle':
                    pairs.remove(pair)

        for pair in list(pairs):
            if pair not in pairs:
                continue
            phase = pair.get('phase', 'entry')
            if phase == 'closing':
                await self.evaluate_live_spread_closing(st, pair, account)
                continue

            if phase == 'entry':
                first = pair.get('first')
                pos, qty = self.live_qty_pos(account, first)
                if qty:
                    await self.live_spread_cancel_entry(pair)
                    pair['entryVolumeRecorded'] = True
                    post_fill_risk = self.live_spread_risk_metrics(pair)
                    if post_fill_risk.get('level2') or post_fill_risk.get('level3') or post_fill_risk.get('volSpike'):
                        reasons = []
                        if post_fill_risk.get('divergenceBps', 0) >= float(self.config.get('liveSpreadDivergenceBps', 35) or 35):
                            reasons.append(f'divergence {post_fill_risk.get("divergenceBps", 0):.0f}bps')
                        if post_fill_risk.get('thinBooks'):
                            reasons.append('thin books')
                        if post_fill_risk.get('volSpike'):
                            reasons.append('volatility spike')
                        reason = 'post-fill risk gate: ' + ' + '.join(reasons)
                        await self.live_spread_rescue_close(first, qty, reason, st, pair)
                        pair.update({'phase': 'closing', 'closeReason': reason, 'closeStartedAt': now_ms(), 'closeQty': {}, 'closeVolumeRecorded': {}})
                        self.live_spread_mark_calm_cooldown(st)
                        self.log('risk', f'LIVE SPREAD first leg rescued before hedge because conditions turned unsafe: {reason}')
                        continue
                    hedge = pair.get('long') if first == pair.get('short') else pair.get('short')
                    hedge_buy = hedge == pair.get('long')
                    first_notional = abs(qty) * float((pos or {}).get('entry') or self.mark(first) or 0)
                    # Both legs deliberately use the same dollar notional. This keeps the
                    # pair balanced and prevents randomized sizing from becoming directional.
                    hedge_notional = first_notional
                    hmark = self.mark(hedge)
                    hmeta = self.market(hedge).get('meta') or {}
                    hqty = self.round_qty(hedge_notional / hmark, hmeta.get('sizeIncrement')) if hmark else 0
                    if hqty <= 0 or hqty * hmark < float(hmeta.get('minNotional') or 0):
                        await self.live_spread_rescue_close(first, qty, 'hedge leg below minimum/invalid', st, pair)
                        pair.update({'phase': 'closing', 'closeReason': 'invalid hedge', 'closeStartedAt': now_ms(), 'closeQty': {'long': abs(qty) if pair.get('long') == first else 0, 'short': abs(qty) if pair.get('short') == first else 0}, 'closeVolumeRecorded': {}})
                        continue
                    try:
                        res = await self.live_trader.place_market(hedge, hedge_buy, hqty, reduce_only=False, slippage_bps=float(self.config.get('liveSpreadHedgeSlippageBps', 60)))
                        statuses = json.dumps(res.get('statuses') or []).lower()
                        if 'rejected' in statuses or 'triggerfailed' in statuses:
                            raise RuntimeError('hedge rejected: ' + statuses[:180])
                        econ = pair.get('economics') or {}
                        cost = float(econ.get('exitCostUsd') or econ.get('costUsd') or (hedge_notional * self.taker_fee_bps(hedge) / 10000 + first_notional * self.taker_fee_bps(first) / 10000))
                        pair.update({'phase': 'hedging', 'hedgeOrderId': res.get('orderId'), 'hedgeStartedAt': now_ms(), 'hedgeQty': hqty, 'estCostsUsd': cost})
                        self.log('trade', f'LIVE SPREAD hedge {"long" if hedge_buy else "short"} {hedge} {hqty:.8f} with market order')
                    except Exception as e:
                        self.execution_error('Live spread hedge failed; closing naked first leg: ' + str(e))
                        await self.live_spread_rescue_close(first, qty, 'hedge order failed', st, pair)
                        pair.update({'phase': 'closing', 'closeReason': 'hedge failed', 'closeStartedAt': now_ms(), 'closeQty': {}, 'closeVolumeRecorded': {}})
                    continue
                entry_guard = None
                for entry_symbol in (first, pair.get('long'), pair.get('short')):
                    guard = self.blocked_reason(entry_symbol)
                    if guard and 'volatility' in guard:
                        entry_guard = guard
                        break
                if entry_guard:
                    await self.live_spread_cancel_entry(pair)
                    if pair in pairs:
                        pairs.remove(pair)
                    self.live_spread_mark_calm_cooldown(st)
                    self.log('risk', f'LIVE SPREAD unfilled entry cancelled during volatility spike: {entry_guard}')
                    continue
                age_sec = (now_ms() - int(pair.get('entryStartedAt') or now_ms())) / 1000
                action_age = (now_ms() - int(pair.get('entryLastActionAt') or now_ms())) / 1000
                if age_sec >= float(self.config.get('liveSpreadEntryTimeoutSec', 120)):
                    await self.live_spread_cancel_entry(pair)
                    pairs.remove(pair)
                    st['cooldownUntil'] = time.time() + 120
                    self.log('info', 'LIVE SPREAD passive entry expired unfilled; staying flat')
                    continue
                if action_age >= max(10.0, float(self.config.get('liveMmRequoteSec', 8)) * 2) and int(pair.get('entryRepriceCount') or 0) < 3:
                    await self.live_spread_cancel_entry(pair)
                    price, qty2 = self.live_price_qty(first, int(pair.get('firstSide') or 1), float(pair.get('targetUsd') or 0), reducing=False)
                    if price and qty2:
                        try:
                            res = await self.live_trader.place_limit(first, int(pair.get('firstSide') or 1) > 0, qty2, price, reduce_only=False, tif='ALO')
                            pair.update({'entryOrderId': self.live_resting_oid(res), 'entryPrice': price, 'entryQty': qty2, 'entryLastActionAt': now_ms(), 'entryRepriceCount': int(pair.get('entryRepriceCount') or 0) + 1})
                            self.log('trade', f'LIVE SPREAD passive entry repriced for {first} ({pair["entryRepriceCount"]}/3)')
                        except Exception as e:
                            self.execution_error('Live spread reprice failed: ' + str(e))
                continue

            if phase == 'hedging':
                legs, _, _ = self.live_spread_metrics(pair, account)
                have_long = abs(float((legs.get('long') or {}).get('qty') or 0)) > 0
                have_short = abs(float((legs.get('short') or {}).get('qty') or 0)) > 0
                if have_long and have_short:
                    pair.update({'phase': 'open', 'openedAt': now_ms()})
                    self.live_spread_journal(st, 'pair-open', pair, {'targetUsd': pair.get('targetUsd'), 'estCostsUsd': pair.get('estCostsUsd')})
                    self.log('trade', f'LIVE SPREAD pair open: long {pair.get("long")} / short {pair.get("short")}')
                    continue
                age = (now_ms() - int(pair.get('hedgeStartedAt') or now_ms())) / 1000
                if age > 8:
                    for leg in legs.values():
                        if abs(float(leg.get('qty') or 0)) > 0:
                            await self.live_spread_rescue_close(leg['symbol'], leg['qty'], 'hedge did not appear', st, pair)
                    pair.update({'phase': 'closing', 'closeReason': 'hedge missing', 'closeStartedAt': now_ms(), 'closeQty': {}, 'closeVolumeRecorded': {}})
                continue

            if phase == 'open':
                legs, pnl, gross = self.live_spread_metrics(pair, account)
                have = {r: abs(float(l.get('qty') or 0)) > 0 for r, l in legs.items()}
                if not any(have.values()):
                    await self.live_spread_finish_if_flat(st, pair, legs)
                    continue
                if not all(have.values()):
                    for role, leg in legs.items():
                        if abs(float(leg.get('qty') or 0)) > 0:
                            await self.live_spread_rescue_close(leg['symbol'], leg['qty'], 'hedge leg missing', st, pair)
                    pair.update({'phase': 'closing', 'closeReason': 'hedge leg missing', 'closeStartedAt': now_ms(), 'closeQty': {}, 'closeVolumeRecorded': {}})
                    continue
                if pair.get('manualCloseRequested'):
                    await self.live_spread_begin_close(st, pair, account, open_orders, 'manual pair close')
                    continue
                # Keep wide catastrophic exchange-native protection on both legs while the bot manages pair exits.
                for role, leg in legs.items():
                    await self.ensure_live_leverage(leg['symbol'])
                    row = lv.setdefault('mm', {}).setdefault(leg['symbol'], {'initialized': True})
                    await self.reconcile_live_mm_protection(leg['symbol'], leg.get('pos') or {}, leg.get('mark') or 1, open_orders, row)
                net = pnl - float(pair.get('estCostsUsd') or 0)
                pair['lastNetUsd'] = net
                try:
                    pair['worstNetUsd'] = min(float(pair.get('worstNetUsd') or 0.0), net)
                except Exception:
                    pair['worstNetUsd'] = net
                try:
                    pair['bestNetUsd'] = max(float(pair.get('bestNetUsd') or 0.0), net)
                except Exception:
                    pair['bestNetUsd'] = net
                risk = self.live_spread_risk_metrics(pair)
                margin_risk = self.live_spread_margin_risk(pair, legs, account)
                if risk.get('volSpike') or risk.get('level2') or risk.get('level3') or margin_risk.get('level2') or margin_risk.get('level3'):
                    self.live_spread_mark_calm_cooldown(st)
                max_loss = float(self.config.get('liveSpreadMaxLossUsd', 5.0))
                effective_max_loss = self.live_spread_dynamic_max_loss(pair, risk, max_loss)
                age_hours = (now_ms() - int(pair.get('openedAt') or now_ms())) / 3600000.0
                max_hold_hours = float(self.config.get('liveSpreadMaxHoldHours', 4.0) or 4.0)
                take_profit = self.live_spread_dynamic_take_profit(pair)
                emergency_reason = None
                confirm_sec = float(self.config.get('liveSpreadWickConfirmSec', 8.0) or 8.0)
                if risk.get('level3'):
                    emergency_reason = 'extreme pair risk: ' + (risk.get('cause') or f'divergence {risk.get("divergenceBps", 0):.0f}bps')
                    confirm_sec = float(self.config.get('liveSpreadExtremeWickConfirmSec', 4.0) or 4.0)
                elif margin_risk.get('level3'):
                    emergency_reason = 'individual leg margin/liquidation risk: ' + (margin_risk.get('cause') or 'margin utilization too high')
                    confirm_sec = float(self.config.get('liveSpreadExtremeWickConfirmSec', 4.0) or 4.0)
                elif net <= -effective_max_loss:
                    emergency_reason = f'emergency max loss net ${net:.2f} / dynamic limit ${effective_max_loss:.2f}'

                if emergency_reason:
                    # Wick-aware protection: require the emergency to persist briefly
                    # or worsen materially. A single unnatural print therefore does not
                    # automatically become a realized market-order loss.
                    start = int(pair.get('emergencySince') or 0)
                    if not start:
                        pair.update({'emergencySince': now_ms(), 'emergencyStartNet': net, 'emergencyReason': emergency_reason})
                        self.log('risk', f'LIVE SPREAD emergency confirmation pending for {pair.get("long")} / {pair.get("short")}: {emergency_reason}')
                    else:
                        start_net = float(pair.get('emergencyStartNet') or net)
                        worsened = net <= start_net - float(self.config.get('liveSpreadWickWorsenUsd', 1.0) or 1.0)
                        confirmed = now_ms() - start >= confirm_sec * 1000
                        if confirmed or worsened:
                            suffix = 'loss worsened' if worsened and not confirmed else f'persisted {confirm_sec:.0f}s'
                            await self.live_spread_flatten_now(st, pair, account, emergency_reason + f'; wick check {suffix}')
                        elif risk.get('level2') or margin_risk.get('level2'):
                            reason_bits = []
                            if risk.get('level2'):
                                reason_bits.append(f'leg divergence/liquidity risk: {risk.get("divergenceBps", 0):.0f}bps' + ((": " + str(risk.get("cause"))) if risk.get("cause") else ""))
                            if margin_risk.get('level2'):
                                reason_bits.append('margin stress: ' + (margin_risk.get('cause') or 'utilization high'))
                            await self.live_spread_derisk_half(st, pair, legs, ' + '.join(reason_bits) + ' while confirming wick')
                else:
                    if pair.get('emergencySince'):
                        self.log('info', f'LIVE SPREAD emergency wick recovered for {pair.get("long")} / {pair.get("short")}; pair remains open')
                    for key in ('emergencySince', 'emergencyStartNet', 'emergencyReason'):
                        pair.pop(key, None)
                    if now_ms() < int(pair.get('profitExitBlockedUntil') or 0):
                        pass
                    elif net >= take_profit:
                        await self.live_spread_begin_close(st, pair, account, open_orders, f'take-profit net ${net:.2f} after costs / dynamic target ${take_profit:.2f}')
                    elif float(pair.get('bestNetUsd') or 0) >= max(take_profit * 0.65, self.live_spread_required_profit_close_net(pair, legs) * 1.35) and net >= self.live_spread_required_profit_close_net(pair, legs) and net <= float(pair.get('bestNetUsd') or 0) * 0.45:
                        await self.live_spread_begin_close(st, pair, account, open_orders, f'MFE giveback close net ${net:.2f} from best ${float(pair.get("bestNetUsd") or 0):.2f}')
                    elif float(pair.get('worstNetUsd') or 0) <= -float(self.config.get('liveSpreadBreakevenArmLossUsd', 2.0) or 2.0) and net >= self.live_spread_exit_buffer_usd():
                        await self.live_spread_begin_close(st, pair, account, open_orders, f'invalidation breakeven net ${net:.2f} after costs')
                    elif risk.get('volSpike') and net >= self.live_spread_exit_buffer_usd():
                        await self.live_spread_begin_close(st, pair, account, open_orders, f'volatility positive net ${net:.2f} after costs')
                    elif age_hours >= max_hold_hours and net >= float(self.config.get('liveSpreadTimeStopMinProfitUsd', 0.5) or 0.5):
                        await self.live_spread_begin_close(st, pair, account, open_orders, f'time stop positive net ${net:.2f} after {age_hours:.1f}h')
                    elif risk.get('level2') or margin_risk.get('level2'):
                        reason_bits = []
                        if risk.get('level2'):
                            reason_bits.append(f'leg divergence/liquidity risk: {risk.get("divergenceBps", 0):.0f}bps' + ((": " + str(risk.get("cause"))) if risk.get("cause") else ""))
                        if margin_risk.get('level2'):
                            reason_bits.append('margin stress: ' + (margin_risk.get('cause') or 'utilization high'))
                        await self.live_spread_derisk_half(st, pair, legs, ' + '.join(reason_bits))
                # Volume-first rule: negative pairs are not closed merely because they aged
                # unless they are inside the configured near-breakeven tolerance. Deeper
                # negative pairs remain hedged unless emergency/disaster/missing-leg risk triggers.

        self.live_spread_sync_root(st)
        self.mark_dirty()
        if not manage_entries:
            return
        if not self.scan_ready:
            lv['lastError'] = 'market scan hydration incomplete; spread entries paused'
            return

        max_pairs = max(1, min(5, int(float(self.config.get('liveSpreadMaxPairs', 1) or 1))))
        if len(pairs) >= max_pairs:
            return
        if time.time() < float(st.get('cooldownUntil') or 0):
            return
        vol_until = float(st.get('volCooldownUntil') or 0)
        if vol_until:
            calm = self.live_spread_calm_cooldown_minutes()
            started = float(st.get('volCooldownStartedAt') or (vol_until - calm * 60))
            vol_until = min(vol_until, started + calm * 60)
        if time.time() < vol_until:
            lv['lastError'] = 'spread volatility cooldown active'
            return
        if lv.get('lastError') == 'spread volatility cooldown active':
            lv['lastError'] = None
        if self.roundtrip_rate_limited():
            lv['lastError'] = 'round-trip rate limit reached'
            return

        used = set()
        for pair in pairs:
            used.update(x for x in (pair.get('long'), pair.get('short'), pair.get('first')) if x)

        # Adopt one recovered opposite pair when the account was restarted flat-statelessly;
        # otherwise unknown/manual exposure blocks new entries for safety.
        nonzero = []
        for p in account.get('positions') or []:
            symbol = p.get('symbol')
            pos, qty = self.live_qty_pos(account, symbol)
            if qty and symbol not in used:
                nonzero.append((symbol, qty, pos))
        if nonzero:
            if len(nonzero) == 2 and nonzero[0][1] * nonzero[1][1] < 0 and len(pairs) < max_pairs:
                long_row = next((x for x in nonzero if x[1] > 0), None)
                short_row = next((x for x in nonzero if x[1] < 0), None)
                if long_row and short_row and long_row[0] not in used and short_row[0] not in used:
                    notionals = [abs(x[1]) * float(x[2].get('mark') or x[2].get('entry') or 0) for x in nonzero]
                    pair = {'pairId': f'recovered-{now_ms()}', 'phase': 'open', 'long': long_row[0], 'short': short_row[0], 'openedAt': now_ms(), 'targetUsd': sum(notionals) / 2, 'estCostsUsd': 0.0, 'closeVolumeRecorded': {}}
                    pairs.append(pair)
                    self.log('risk', f'LIVE SPREAD recovered open pair after restart: long {long_row[0]} / short {short_row[0]}')
                    self.live_spread_sync_root(st)
                    return
            lv['lastError'] = 'live account has non-pair positions; use a flat dedicated sub-account'
            return
        if lv.get('lastError') == 'live account has non-pair positions; use a flat dedicated sub-account':
            lv['lastError'] = None

        # Clean only unknown non-protective resting orders in the dedicated live account before a new pair.
        known_order_ids = {str(p.get('entryOrderId') or '') for p in pairs if p.get('entryOrderId')}
        for od in open_orders:
            o = self.live_open_order_row(od) or {}
            oid = str(o.get('orderId') or o.get('oid') or '')
            if oid in known_order_ids:
                continue
            if not self.live_protective_orders([od], o.get('symbol')) and not o.get('reduceOnly'):
                await self.cancel_live_mm_order(o.get('symbol'), o.get('orderId') or o.get('oid'))

        crypto_open = sum(1 for p in pairs if spread_pair_group(p.get('long'), p.get('short')) == 'crypto')
        tradfi_open = sum(1 for p in pairs if spread_pair_group(p.get('long'), p.get('short')) == 'tradfi')
        max_crypto = int(float(self.config.get('liveSpreadMaxCryptoPairs', 3) or 0))
        max_tradfi = int(float(self.config.get('liveSpreadMaxTradFiPairs', 1) or 0))
        # Keep crypto as the majority while reserving the smaller stock allocation:
        # total 3 targets 2 crypto + 1 stock, total 4 targets 3 + 1, and total 5
        # targets 3 crypto + 2 stock. The stock cap is enforced as well as reserved;
        # otherwise cheap stock fees can invert the user's intended 3/4-vs-1/2 mix.
        target_tradfi = min(max_tradfi, max(0, (max_pairs + 1) // 3)) if max_tradfi > 0 and max_pairs > 1 else 0
        effective_max_crypto = min(max_crypto, max_pairs - target_tradfi)
        effective_max_tradfi = target_tradfi
        allowed_groups = set()
        if crypto_open < effective_max_crypto:
            allowed_groups.add('crypto')
        if tradfi_open < effective_max_tradfi:
            allowed_groups.add('tradfi')
        if not allowed_groups:
            lv['lastError'] = 'spread group pair slots full'
            return
        if lv.get('lastError') == 'spread group pair slots full':
            lv['lastError'] = None
        choice = self.live_spread_choice(exclude=used, allowed_groups=allowed_groups)
        if not choice:
            return
        base_target, min_leg_usd, max_leg_usd = self.live_spread_random_leg_usd()
        target, sizing = self.live_spread_dynamic_target(choice, base_target, account, min_allowed_usd=min_leg_usd)
        if target <= 0:
            lv['lastError'] = 'spread entry blocked: ' + str(sizing.get('reason') or 'dynamic size unavailable')
            return
        weak_liquidity = self.live_spread_entry_liquidity_reason(choice, target)
        if weak_liquidity:
            st['cooldownUntil'] = time.time() + 240
            self.log('info', 'LIVE SPREAD entry blocked by weak liquidity/spike filter: ' + weak_liquidity)
            return
        entry_risk = self.live_spread_risk_metrics({'long': choice.get('long'), 'short': choice.get('short'), 'targetUsd': target, 'correlation': choice.get('correlation')})
        if entry_risk.get('level2') or entry_risk.get('volSpike'):
            st['cooldownUntil'] = time.time() + 240
            reasons = []
            if entry_risk.get('divergenceBps', 0) >= float(self.config.get('liveSpreadDivergenceBps', 35) or 35):
                reasons.append(f'15m leg divergence {entry_risk.get("divergenceBps", 0):.0f}bps')
            if entry_risk.get('thinBooks'):
                reasons.append('thin visible books')
            if entry_risk.get('volSpike'):
                reasons.append('volatility spike')
            self.log('info', 'LIVE SPREAD entry blocked by pre-entry risk gate: ' + ' + '.join(reasons))
            return
        econ = self.live_spread_expected_economics(choice, target)
        configured_min_expected = float(self.config.get('liveSpreadMinExpectedNetUsd', 0.02) or 0)
        # Positive expected value must survive estimation uncertainty. Require at
        # least a 50% margin over modeled round-trip cost even when the user sets
        # the absolute floor to zero; otherwise one cent of noisy model edge could
        # justify a pair with dollars of tail risk.
        uncertainty_cost_mult = 0.25 if self.spread_volume_mode() else 0.50
        min_expected = max(configured_min_expected, float(econ.get('costUsd') or 0) * uncertainty_cost_mult)
        if float(econ.get('netTargetUsd') or 0) < min_expected:
            st['cooldownUntil'] = time.time() + 300
            self.log('info', f'LIVE SPREAD entry blocked: expected net ${econ.get("netTargetUsd", 0):.2f} after costs below ${min_expected:.2f} uncertainty-adjusted minimum')
            return
        pair = {'pairId': f'sp-{now_ms()}-{len(pairs)+1}', 'phase': 'idle', 'economics': econ, 'sizing': sizing, 'pairGroup': choice.get('pairGroup'), 'randomMinLegUsd': min_leg_usd, 'randomMaxLegUsd': max_leg_usd, 'correlation': choice.get('correlation'), 'hedgeFeeBps': choice.get('hedgeFeeBps'), 'pairDefinition': choice.get('pairDefinition'), 'regimeMode': choice.get('regimeMode'), 'spreadZScore': choice.get('spreadZScore'), 'spreadDriftZ': choice.get('spreadDriftZ'), 'meanReversion': choice.get('meanReversion'), 'volRatio': choice.get('volRatio'), 'volExpansion': choice.get('volExpansion'), 'spreadVolBps': choice.get('spreadVolBps'), 'betaSpreadVolBps': choice.get('betaSpreadVolBps'), 'beta': choice.get('beta'), 'betaZscore': choice.get('betaZscore'), 'structuralBreak': choice.get('structuralBreak'), 'structuralBreakZ': choice.get('structuralBreakZ'), 'spreadShortDriftZ': choice.get('spreadShortDriftZ'), 'expectedEvidenceZ': choice.get('expectedEvidenceZ'), 'expectedEvidenceSamples': choice.get('expectedEvidenceSamples'), 'expectedEvidenceWinRate': choice.get('expectedEvidenceWinRate'), 'conditionalReversionMeanZ': choice.get('conditionalReversionMeanZ'), 'conditionalContinuationMeanZ': choice.get('conditionalContinuationMeanZ'), 'betaStable': choice.get('betaStable'), 'residualBetaGap': choice.get('residualBetaGap'), 'spreadModelVersion': 2, 'entrySpreadDataReady': True}
        if float(sizing.get('sizeFactor') or 1) < 0.999:
            self.log('info', f'LIVE SPREAD dynamic size reduced to ${target:.2f} for liquidity/volatility/exposure')
        if await self.live_spread_place_entry(st, pair, choice, target):
            pairs.append(pair)
            self.live_spread_sync_root(st)
        self.mark_dirty()

    async def live_start_open(self, symbol, side, usd):
        lv = self.live_state()
        lp = lv.setdefault('pace', {'phase': 'idle'})
        if not self.config.get('liveMakerEntry', True):
            price = self.mark(symbol)
            qty = usd / price if price else 0
        else:
            price, qty = self.live_price_qty(symbol, side, usd)
        if not price or qty <= 0:
            return False
        if float((self.market(symbol).get('meta') or {}).get('minNotional') or 0) > qty * price:
            self.log('error', f'Live order below BULK minimum for {symbol}')
            return False
        try:
            await self.ensure_live_leverage(symbol)
            if self.config.get('liveMakerEntry', True):
                res = await self.live_trader.place_limit(symbol, side > 0, qty, price, reduce_only=False, tif='ALO')
                maker = True
            else:
                res = await self.live_trader.place_market(symbol, side > 0, qty, reduce_only=False, slippage_bps=30)
                maker = False
            if 'rejected' in json.dumps(res.get('statuses') or []).lower():
                self.log('error', 'Live opening order rejected: ' + json.dumps(res.get('statuses'))[:240])
                lp.update({'phase': 'idle', 'lastClose': now_ms()})
                return False
            self.execution_ok()
            lp.update({
                'phase': 'opening', 'symbol': symbol, 'side': side, 'qty': qty, 'targetUsd': usd,
                'orderId': res.get('orderId'), 'orderPrice': price, 'maker': maker, 'startedAt': now_ms(), 'openedAt': None, 'fallbackTried': False, 'repriceCount': 0,
            })
            self.log('trade', f'LIVE opening {"long" if side > 0 else "short"} {symbol} (${usd:.0f}) with {"maker limit" if maker else "market"} order')
            self.mark_dirty()
            return True
        except Exception as e:
            self.execution_error('Live opening order failed: ' + str(e))
            lp['phase'] = 'idle'
            return False

    async def live_start_close(self, lp, account):
        symbol = lp['symbol']
        pos = self.live_pos(account, symbol)
        if not pos:
            lp.update({'phase': 'idle', 'lotId': None, 'lastClose': now_ms()})
            return False
        actual_qty = abs(float(pos.get('size') or lp.get('qty') or 0))
        side = -1 if float(pos.get('size') or 0) > 0 else 1
        try:
            if self.config.get('liveCloseMarket', True):
                res = await self.live_trader.place_market(symbol, side > 0, actual_qty, reduce_only=True, slippage_bps=40)
                maker = False
                price = self.mark(symbol)
            else:
                price, _ = self.live_price_qty(symbol, side, actual_qty * (self.mark(symbol) or 1), reducing=True)
                res = await self.live_trader.place_limit(symbol, side > 0, actual_qty, price, reduce_only=True, tif='ALO')
                maker = True
            self.execution_ok()
            lp.update({'phase': 'closing', 'closeOrderId': res.get('orderId'), 'closeStartedAt': now_ms(), 'closeMaker': maker, 'closeQty': actual_qty, 'closePrice': price, 'closeFallbackTried': False, 'closeRepriceCount': 0})
            self.log('trade', f'LIVE closing {symbol} with {"market" if not maker else "maker limit"} order')
            self.mark_dirty()
            return True
        except Exception as e:
            self.execution_error('Live close order failed: ' + str(e))
            return False

    async def evaluate_live_pace(self):
        if not self.active() or not self.config.get('paceEnabled') or not self.live_ready():
            return
        lv = self.live_state()
        lp = lv.setdefault('pace', {'phase': 'idle'})
        pace = self.state.setdefault('pace', {'lotId': None, 'lastClose': 0, 'nextSide': 1})
        target = float(self.config.get('dailyVolumeTargetUsd', 0))
        if target <= 0 or float(self.state.get('dayVolumeUsd', 0)) >= target:
            return
        account = await self.live_account()
        if not account or account.get('error'):
            self.execution_error('Live account/API unavailable: ' + ((account or {}).get('error') or 'account unavailable'))
            return
        self.execution_ok()
        phase = lp.get('phase', 'idle')
        if phase == 'opening':
            pos = self.live_pos(account, lp.get('symbol'))
            order = self.live_order(account, lp.get('orderId'))
            side = int(lp.get('side') or 1)
            if pos and (float(pos.get('size') or 0) * side) >= float(lp.get('qty') or 0) * 0.92:
                lp['phase'] = 'holding'
                lp['openedAt'] = now_ms()
                self.log('trade', f'LIVE {lp["symbol"]} opening order filled')
                return
            age = (now_ms() - int(lp.get('startedAt') or now_ms())) / 1000
            if age >= float(self.config.get('liveMakerWaitSec', 25)):
                try:
                    if order and lp.get('orderId'):
                        await self.live_trader.cancel(lp['symbol'], lp['orderId'])
                        self.log('info', f'Live maker order for {lp["symbol"]} expired unfilled and was cancelled')
                except Exception as e:
                    self.execution_error('Could not cancel expired live order: ' + str(e))
                if pos and float(pos.get('size') or 0) * side > 0:
                    actual = abs(float(pos.get('size') or 0))
                    lp.update({'phase': 'holding', 'openedAt': now_ms(), 'qty': actual, 'orderId': None})
                    self.log('trade', f'LIVE {lp["symbol"]} partially filled; managing actual inventory only')
                    return
                if int(lp.get('repriceCount') or 0) < 2 and not lp.get('fallbackTried'):
                    try:
                        price, qty = self.live_price_qty(lp['symbol'], side, float(lp.get('targetUsd') or lp.get('qty', 0) * (lp.get('orderPrice') or 1)))
                        if price and qty > 0:
                            res = await self.live_trader.place_limit(lp['symbol'], side > 0, qty, price, reduce_only=False, tif='ALO')
                            lp.update({'orderId': res.get('orderId'), 'orderPrice': price, 'qty': qty, 'startedAt': now_ms(), 'repriceCount': int(lp.get('repriceCount') or 0) + 1})
                            self.log('trade', f'LIVE stale maker entry repriced for {lp["symbol"]} ({lp["repriceCount"]}/2)')
                            return
                    except Exception as e:
                        self.execution_error('Live maker reprice failed: ' + str(e))
                if self.config.get('liveTakerFallback') and not lp.get('fallbackTried'):
                    try:
                        res = await self.live_trader.place_market(lp['symbol'], side > 0, float(lp.get('qty') or 0), reduce_only=False, slippage_bps=35)
                        lp.update({'orderId': res.get('orderId'), 'maker': False, 'startedAt': now_ms(), 'fallbackTried': True})
                        self.log('trade', 'LIVE maker entry expired; fallback market order sent')
                    except Exception as e:
                        self.execution_error('Live taker fallback failed: ' + str(e))
                        lp.update({'phase': 'idle', 'lastClose': now_ms(), 'symbol': None, 'orderId': None})
                else:
                    lp.update({'phase': 'idle', 'lastClose': now_ms(), 'symbol': None, 'orderId': None})
            elif not order and age > 4:
                # No resting order and no position: usually an ALO rejection/cancel.
                lp.update({'phase': 'idle', 'lastClose': now_ms(), 'symbol': None, 'orderId': None})
                self.log('info', 'Live opening order ended without a fill; staying flat')
            return
        if phase == 'holding':
            pos = self.live_pos(account, lp.get('symbol'))
            if not pos:
                lp.update({'phase': 'idle', 'lastClose': now_ms()})
                return
            age = (now_ms() - int(lp.get('openedAt') or now_ms())) / 1000
            size = float(pos.get('size') or 0)
            m = self.mark(lp.get('symbol')) or float(pos.get('mark') or pos.get('entry') or 0)
            pnl = (m - float(pos.get('entry') or m)) * size
            loss_limit = float(self.config.get('paceMaxLossUsd', 0.35))
            atr_pct = float((self.market(lp.get('symbol')).get('meta') or {}).get('atrPct') or 0)
            if atr_pct > 0:
                atr_stop = abs(size * float(pos.get('entry') or m)) * (atr_pct / 100) * float(self.config.get('atrStopMultiple', 1.5))
                loss_limit = min(loss_limit, max(0.03, atr_stop))
            guard_block = self.blocked_reason(lp.get('symbol'))
            if age >= float(self.config.get('paceHoldSec', 60)) or pnl <= -loss_limit or (guard_block and age >= 5):
                if guard_block and age < float(self.config.get('paceHoldSec', 60)):
                    self.log('risk', f'LIVE {lp.get("symbol")} reducing early: {guard_block}')
                await self.live_start_close(lp, account)
            return
        if phase == 'closing':
            pos = self.live_pos(account, lp.get('symbol'))
            if not pos or abs(float(pos.get('size') or 0)) <= float(lp.get('closeQty') or 1) * 0.08:
                px = float(lp.get('closePrice') or self.mark(lp.get('symbol')) or 0)
                self.record_roundtrip()
                side = int(lp.get('side') or 1)
                pace['nextSide'] = -side
                pace['lastClose'] = now_ms()
                lp.update({'phase': 'idle', 'lastClose': now_ms(), 'symbol': None, 'orderId': None, 'closeOrderId': None})
                self.log('trade', 'LIVE paced round-trip completed')
            else:
                age = (now_ms() - int(lp.get('closeStartedAt') or now_ms())) / 1000
                if age > float(self.config.get('liveMakerWaitSec', 25)) and not self.config.get('liveCloseMarket', False):
                    try:
                        if lp.get('closeOrderId') and not lp.get('closeFallbackTried'):
                            await self.live_trader.cancel(lp['symbol'], lp['closeOrderId'])
                    except Exception:
                        pass
                    if int(lp.get('closeRepriceCount') or 0) < 1 and not lp.get('closeFallbackTried'):
                        try:
                            qty = abs(float(pos.get('size') or lp.get('closeQty') or lp.get('qty') or 0))
                            side_close = float(pos.get('size') or 0) < 0
                            price, _ = self.live_price_qty(lp['symbol'], 1 if side_close else -1, qty * (self.mark(lp['symbol']) or 1), reducing=True)
                            if price and qty > 0:
                                res = await self.live_trader.place_limit(lp['symbol'], side_close, qty, price, reduce_only=True, tif='ALO')
                                lp.update({'closeOrderId': res.get('orderId'), 'closeStartedAt': now_ms(), 'closeMaker': True, 'closePrice': price, 'closeQty': qty, 'closeRepriceCount': int(lp.get('closeRepriceCount') or 0) + 1})
                                self.log('trade', f'LIVE stale maker close repriced for {lp["symbol"]}')
                                return
                        except Exception as e:
                            self.execution_error('Live close reprice failed: ' + str(e))
                    if self.config.get('liveCloseFallback', True) and not lp.get('closeFallbackTried'):
                        try:
                            qty = abs(float(pos.get('size') or lp.get('closeQty') or lp.get('qty') or 0))
                            side_close = float(pos.get('size') or 0) < 0
                            res = await self.live_trader.place_market(lp['symbol'], side_close, qty, reduce_only=True, slippage_bps=60)
                            lp.update({'closeOrderId': res.get('orderId'), 'closeStartedAt': now_ms(), 'closeMaker': False, 'closeFallbackTried': True})
                            self.log('risk', 'LIVE maker close expired; fallback reduce-only market close sent')
                        except Exception as e:
                            self.execution_error('Live fallback close failed: ' + str(e))
                            lp['phase'] = 'holding'
                    elif lp.get('closeFallbackTried') and age > float(self.config.get('liveMakerWaitSec', 25)) * 2:
                        self.execution_error('Live close order did not flatten position after fallback')
                        lp['phase'] = 'holding'
                    else:
                        lp['phase'] = 'holding'
                        self.log('error', 'Live maker close expired unfilled; position is still open')
            return
        # idle: start a new small round trip after cooldown.
        last_close = max(int(lp.get('lastClose') or 0), int(pace.get('lastClose') or 0))
        if now_ms() - last_close < float(self.config.get('paceCooldownSec', 45)) * 1000:
            return
        if self.roundtrip_rate_limited():
            lv['lastError'] = 'round-trip rate limit reached'
            return
        if (account.get('positions') or []) and not lp.get('symbol'):
            # Safety: this simple live mode expects a dedicated flat wallet/sub-account.
            lv['lastError'] = 'live wallet already has positions; use a flat dedicated account or close them first'
            return
        if (account.get('openOrders') or []) and phase == 'idle':
            # Never stack duplicate paced orders over unrelated/resting orders.
            lv['lastError'] = 'live wallet already has open orders; cancel them or wait before pacing'
            return
        choices = []
        for s in self.selected:
            if self.blocked_reason(s):
                continue
            t = self.market(s).get('ticker') or {}
            m = self.mark(s)
            if m:
                choices.append((float(t.get('quoteVolume') or 0), s, m))
        if not choices:
            return
        choices.sort(reverse=True)
        _, symbol, _m = choices[0]
        usd = min(float(self.config.get('liveMaxOrderUsd', 75)), max(float(self.config.get('paceOrderUsd', 50)), float((self.market(symbol).get('meta') or {}).get('minNotional') or 0), 50.0))
        if usd > float(self.config.get('maxPerSymbolUsd', 180)):
            return
        side = int(pace.get('nextSide') or 1)
        if self.config.get('directionalSignals', True):
            sig_side = int(self.direction_signal(symbol).get('side') or 0)
            if sig_side:
                side = sig_side
            elif self.config.get('cheapMode', True):
                return
        await self.live_start_open(symbol, side, usd)

    async def evaluate_pace(self):
        if not self.active():
            return
        pace = self.state.setdefault('pace', {'lotId': None, 'lastClose': 0, 'nextSide': 1})
        lot_id = pace.get('lotId')
        lot = next((l for l in self.state['lots'] if l.get('id') == lot_id), None)
        if lot:
            m = self.mark(lot['symbol'])
            age = (now_ms() - int(lot['time'])) / 1000
            pnl = int(lot['side']) * ((m or float(lot['entry'])) - float(lot['entry'])) * float(lot['qty']) if m else 0
            if age >= float(self.config.get('paceHoldSec', 60)) or pnl <= -float(self.config.get('paceMaxLossUsd', 0.35)):
                self.close_lots(lambda l, lid=lot['id']: l.get('id') == lid, 'paced volume exit', strategy='pace', maker=False)
                self.record_roundtrip()
                pace['lotId'] = None
                pace['lastClose'] = now_ms()
                pace['nextSide'] = -int(lot['side'])
            return
        if pace.get('lotId') and not lot:
            pace['lotId'] = None
        if not self.config.get('paceEnabled'):
            return
        if self.config.get('liveTradingEnabled'):
            if self.config.get('liveMmEnabled'):
                return
            await self.evaluate_live_pace()
            return
        if self.config.get('cheapMode', True):
            # Paper paced volume was simulated as taker flow, which made volume look cheap
            # to generate but expensive in real execution. Cheap mode relies on passive MM volume.
            return
        target = float(self.config.get('dailyVolumeTargetUsd', 0))
        if target <= 0 or float(self.state.get('dayVolumeUsd', 0)) >= target:
            return
        if now_ms() - int(pace.get('lastClose', 0)) < float(self.config.get('paceCooldownSec', 45)) * 1000:
            return
        if self.roundtrip_rate_limited():
            return
        # Use the most liquid non-blocked market, because tight books make required volume cheapest.
        choices = []
        for s in self.selected:
            if self.blocked_reason(s):
                continue
            t = self.market(s).get('ticker') or {}
            m = self.mark(s)
            if m:
                choices.append((float(t.get('quoteVolume') or 0), s, m))
        if not choices:
            return
        choices.sort(reverse=True)
        _, symbol, m = choices[0]
        usd = max(float(self.config.get('paceOrderUsd', 50)), float((self.market(symbol).get('meta') or {}).get('minNotional') or 0), 50.0)
        if self.gross() + usd > float(self.config.get('maxGrossUsd', 500)) or self.symbol_exposure(symbol) + usd > float(self.config.get('maxPerSymbolUsd', 180)):
            return
        side = int(pace.get('nextSide') or 1)
        if self.config.get('directionalSignals', True):
            sig_side = int(self.direction_signal(symbol).get('side') or 0)
            if sig_side:
                side = sig_side
        if self.config.get('oneWayMode', True):
            net = self.net_symbol_qty(symbol)
            if net and (net > 0) != (side > 0):
                return
        px = self.taker_price(symbol, side)
        if not px:
            return
        row = self.apply_fill(symbol, side, usd / px, px, 'pace', maker=False, reduce_same_strategy=True)
        if row and row.get('lotId'):
            pace['lotId'] = row['lotId']
            self.log('info', f'Paced volume opened {"long" if side > 0 else "short"} {symbol} for ${usd:.0f}; target today ${target:.0f}')

    def evaluate_dn_entries(self):
        if not self.active() or not self.config.get('dnEnabled'):
            return
        pairs = self.state.setdefault('pairs', [])
        if len(pairs) >= int(self.config.get('dnMaxPairs', 2)):
            return
        cooldown_ms = float(self.config.get('dnCooldownMin', 20)) * 60000
        recent_closed = self.state.get('closedPairs', [])[-1:]
        if recent_closed and now_ms() - int(recent_closed[0].get('closeTime', 0)) < cooldown_ms:
            return
        min_vol = float(self.config.get('dnMinVolume24hUsd', 100000))
        symbols = []
        for s, mk in self.markets.items():
            t = mk.get('ticker') or {}
            if not self.mark(s) or t.get('fundingRate') is None:
                continue
            if float(t.get('quoteVolume') or 0) < min_vol:
                continue
            if self.config.get('dnCryptoOnly', True) and asset_class(s) != 'crypto':
                continue
            if self.blocked_reason(s):
                continue
            symbols.append(s)
        best = None
        for longs in symbols:
            for shorts in symbols:
                if longs == shorts or asset_class(longs) != asset_class(shorts):
                    continue
                ann_l = self.funding_ann(longs)
                ann_s = self.funding_ann(shorts)
                diff = ann_s - ann_l
                if best is None or diff > best[0]:
                    best = (diff, longs, shorts, ann_l, ann_s)
        if not best:
            return
        diff, longs, shorts, ann_l, ann_s = best
        n = max(float(self.config.get('dnOrderUsd', 75)), 50.0)
        hold_h = float(self.config.get('dnExpectedHoldHours', 24))
        cost_rate = (float(self.config.get('takerFeeBps', 0)) + float(self.config.get('slippageBps', 0))) / 10000
        expected_carry_usd = n * diff / 100 * hold_h / 8760
        roundtrip_cost_usd = 4 * n * cost_rate
        if diff < float(self.config.get('dnMinCarryAprPct', 35)) or expected_carry_usd <= roundtrip_cost_usd:
            return
        if self.gross() + 2 * n > float(self.config.get('maxGrossUsd', 500)):
            return
        used = {p.get('long') for p in pairs} | {p.get('short') for p in pairs}
        if longs in used or shorts in used:
            return
        if self.config.get('oneWayMode', True):
            nl, ns = self.net_symbol_qty(longs), self.net_symbol_qty(shorts)
            if (nl and nl < 0) or (ns and ns > 0):
                return
        pid = uuid.uuid4().hex[:10]
        lp = self.taker_price(longs, 1)
        sp = self.taker_price(shorts, -1)
        if not lp or not sp:
            return
        self.apply_fill(longs, 1, n / lp, lp, 'dn', maker=False, pair_id=pid, reduce_same_strategy=False)
        self.apply_fill(shorts, -1, n / sp, sp, 'dn', maker=False, pair_id=pid, reduce_same_strategy=False)
        pair = {'id': pid, 'long': longs, 'short': shorts, 'assetClass': asset_class(longs), 'notionalUsd': n, 'openTime': now_ms(), 'entryLong': lp, 'entryShort': sp, 'openCarryApr': diff, 'status': 'open'}
        pairs.append(pair)
        self.log('trade', f'DN pair opened: long {longs} / short {shorts}, carry spread {diff:.1f}% APR, expected net ${expected_carry_usd-roundtrip_cost_usd:.2f}')

    def repair_dn_pair_tracking(self):
        """Rebuild pair metadata for DN lots whose pair row was lost after a restart or failed close."""
        open_ids = {p.get('id') for p in self.state.get('pairs', [])}
        groups = {}
        for lot in self.state.get('lots', []):
            if lot.get('strategy') != 'dn' or not lot.get('pairId'):
                continue
            pid = lot.get('pairId')
            if pid not in open_ids:
                groups.setdefault(pid, []).append(lot)
        for pid, lots in groups.items():
            long_lot = next((l for l in lots if int(l.get('side') or 0) > 0), None)
            short_lot = next((l for l in lots if int(l.get('side') or 0) < 0), None)
            if not long_lot or not short_lot:
                continue
            open_time = min(int(l.get('time') or now_ms()) for l in lots)
            pair = {
                'id': pid,
                'long': long_lot['symbol'], 'short': short_lot['symbol'],
                'assetClass': asset_class(long_lot['symbol']),
                'notionalUsd': max(float(long_lot.get('qty') or 0) * float(long_lot.get('entry') or 0), float(short_lot.get('qty') or 0) * float(short_lot.get('entry') or 0)),
                'openTime': open_time,
                'entryLong': float(long_lot.get('entry') or 0), 'entryShort': float(short_lot.get('entry') or 0),
                'openCarryApr': self.funding_ann(short_lot['symbol']) - self.funding_ann(long_lot['symbol']),
                'status': 'open', 'recovered': True,
            }
            self.state.setdefault('pairs', []).append(pair)
            self.log('risk', f'Recovered DN pair tracking for {pair["long"]} / {pair["short"]}')
            self.mark_dirty()

    def evaluate_dn_exits(self):
        for pair in list(self.state.get('pairs', [])):
            lots = self.pair_lots(pair)
            if not lots:
                self.state['pairs'].remove(pair)
                continue
            gross_pnl, net_after_exit, gross = self.pair_value(pair)
            ann_l = self.funding_ann(pair['long'])
            ann_s = self.funding_ann(pair['short'])
            carry = ann_s - ann_l
            age_h = (now_ms() - int(pair.get('openTime', now_ms()))) / 3600000
            n = float(pair.get('notionalUsd') or gross / 2 or 1)
            reason = None
            if carry < float(self.config.get('dnExitAprPct', 8)):
                reason = 'carry faded'
            elif net_after_exit >= n * float(self.config.get('dnTakeProfitPct', 1)) / 100:
                reason = 'take profit'
            elif net_after_exit <= -n * float(self.config.get('dnStopLossPct', 2.5)) / 100:
                reason = 'pair stop loss'
            elif age_h >= float(self.config.get('dnMaxHoldHours', 36)):
                reason = 'max hold'
            if not reason:
                continue
            pid = pair['id']
            lot_count = len(lots)
            closed_count = self.close_lots(lambda l, pid=pid: l.get('pairId') == pid, reason, strategy='dn-exit', maker=False)
            if closed_count < lot_count:
                self.log('error', f'DN pair close incomplete for {pair["long"]} / {pair["short"]}: {closed_count}/{lot_count}; will retry')
                continue
            pair['status'] = 'closed'
            pair['closeTime'] = now_ms()
            pair['closeReason'] = reason
            pair['netPnlUsd'] = money(net_after_exit)
            self.state['pairs'].remove(pair)
            self.state.setdefault('closedPairs', []).append(pair)
            self.state['closedPairs'] = self.state['closedPairs'][-100:]
            self.log('trade', f'DN pair closed ({reason}): long {pair["long"]} / short {pair["short"]}, est net ${net_after_exit:.2f}')

    def evaluate_atr_stops(self):
        mult = float(self.config.get('atrStopMultiple', 1.5))
        if mult <= 0:
            return
        for lot in list(self.state.get('lots', [])):
            if lot.get('strategy') not in ('mm', 'pace'):
                continue
            m = self.mark(lot['symbol'])
            if not m:
                continue
            atr_pct = float((self.market(lot['symbol']).get('meta') or {}).get('atrPct') or 0)
            if atr_pct <= 0:
                continue
            pnl = int(lot['side']) * (m - float(lot['entry'])) * float(lot['qty'])
            stop_usd = abs(float(lot['qty']) * float(lot['entry'])) * (atr_pct / 100) * mult
            if pnl <= -max(0.05, stop_usd):
                lid = lot['id']
                n = self.close_lots(lambda l, lid=lid: l.get('id') == lid, f'ATR stop ({atr_pct:.2f}% x {mult:g})', strategy='risk', maker=False)
                if n:
                    self.log('risk', f'ATR stop closed {lot["symbol"]} {lot.get("strategy")} lot at ${pnl:.2f}')

    def evaluate_risk(self):
        eq = self.equity()
        peak = float(self.state.get('peakEquityUsd') or eq)
        day_start = float(self.state.get('dayStartEquityUsd') or eq)
        using_live = False
        if self.config.get('liveTradingEnabled') and (self.wallet_status or {}).get('authorized') is True:
            acct = (self._live_account_cache or {}).get('data') or {}
            try:
                live_eq = float(acct.get('equity'))
            except Exception:
                live_eq = None
            if live_eq and live_eq > 0:
                using_live = True
                eq = live_eq
                lr = self.state.setdefault('liveRisk', {'dayKey': None, 'dayStartEquityUsd': None, 'peakEquityUsd': None})
                if lr.get('dayKey') != day_key():
                    lr['dayKey'] = day_key()
                    lr['dayStartEquityUsd'] = eq
                if not lr.get('peakEquityUsd') or eq > float(lr.get('peakEquityUsd') or 0):
                    lr['peakEquityUsd'] = eq
                peak = float(lr.get('peakEquityUsd') or eq)
                day_start = float(lr.get('dayStartEquityUsd') or eq)
        dd = (peak - eq) / peak * 100 if peak > 0 else 0
        daily = (day_start - eq) / day_start * 100 if day_start > 0 else 0
        reason = None
        if dd >= float(self.config.get('maxDrawdownPct', 8)):
            reason = f'max drawdown hit ({dd:.1f}%)'
        elif daily >= float(self.config.get('maxDailyLossPct', 3)):
            reason = f'daily loss limit hit ({daily:.1f}%)'
        if reason and not self.state.get('halted'):
            self.state['halted'] = True
            self.state['riskReason'] = reason
            self.log('risk', 'Risk halt: ' + reason)
            if self.config.get('closeOnRisk'):
                n = self.close_lots(lambda l: True, 'risk flatten', strategy='risk', maker=False)
                self.log('risk', f'Risk flatten closed {n} paper lots')
                if using_live or self.config.get('liveTradingEnabled'):
                    try:
                        asyncio.get_running_loop().create_task(self.live_flatten())
                    except Exception:
                        pass
        return {'equity': eq, 'drawdownPct': dd, 'dailyLossPct': daily, 'liveAccount': using_live}

    async def evaluate(self):
        if self.news_guard and self.config.get('newsGuardEnabled'):
            try:
                await self.news_guard.update()
            except Exception:
                pass
        async with self._lock:
            self.update_day()
            t = time.time()
            dt = min(10, max(0, t - float(self.last_eval or t)))
            self.last_eval = t
            self.accrue_funding(dt)
            self.update_markouts()
            managed = set(self.selected)
            managed.update(l.get('symbol') for l in self.state.get('lots', []) if l.get('strategy') == 'mm')
            for s in sorted(x for x in managed if x):
                self.refresh_quote(s)
            await self.reconcile_live_fills()
            await self.reconcile_live_economics()
            await self.evaluate_pace()
            await self.evaluate_live_mm()
            self.repair_dn_pair_tracking()
            self.evaluate_dn_entries()
            self.evaluate_dn_exits()
            self.evaluate_atr_stops()
            risk = self.evaluate_risk()
            if time.time() - self.last_save > 4:
                self.save()


    async def live_flatten(self):
        """Cancel all live orders and market-close all positions on the connected wallet."""
        if not self.wallet_store or not self.wallet_store.owner or not self.live_trader:
            return 0
        closed = 0
        try:
            await self.live_trader.cancel_all()
        except Exception as e:
            self.log('error', 'Live cancel-all failed: ' + str(e))
        account = await self.live_account(force=True)
        for p in (account or {}).get('positions') or []:
            try:
                size = float(p.get('size') or 0)
                if not size:
                    continue
                side = size < 0  # buy to close a short, sell to close a long
                await self.live_trader.place_market(p['symbol'], side, abs(size), reduce_only=True, slippage_bps=60)
                closed += 1
                self.log('risk', f'LIVE flatten market-close sent for {p["symbol"]}')
            except Exception as e:
                self.log('error', f'Live flatten failed for {p.get("symbol")}: {e}')
        lp = self.live_state().setdefault('pace', {'phase': 'idle'})
        lp.update({'phase': 'idle', 'symbol': None, 'orderId': None, 'closeOrderId': None, 'lastClose': now_ms()})
        self.mark_dirty()
        return closed

    def flatten(self):
        n = self.close_lots(lambda l: True, 'manual flatten', strategy='manual', maker=False)
        self.state.setdefault('quotes', {}).clear()
        self.log('info', f'Manual flatten closed {n} lots')
        return n

    def reset(self):
        self.state = self._fresh_state()
        self.mark_dirty()
        self.save(force=True)
        self.log('info', 'Paper account reset')

    def strategy_stats_public(self):
        rows = []
        keys = set()
        for sym, strategies in (self.state.get('strategyStats') or {}).items():
            for strat in strategies:
                keys.add((sym, strat))
        for lot in self.state.get('lots', []):
            keys.add((lot.get('symbol'), lot.get('strategy') or 'unknown'))
        for sym, strat in sorted(keys):
            st = dict((self.state.get('strategyStats') or {}).get(sym, {}).get(strat, {}) or {})
            open_notional = 0.0
            open_price_pnl = 0.0
            for lot in self.state.get('lots', []):
                if lot.get('symbol') != sym or (lot.get('strategy') or 'unknown') != strat:
                    continue
                m = self.mark(sym) or float(lot.get('entry') or 0)
                open_notional += abs(float(lot.get('qty') or 0)) * m
                open_price_pnl += int(lot.get('side') or 0) * (m - float(lot.get('entry') or m)) * float(lot.get('qty') or 0)
            volume = float(st.get('volumeUsd', 0) or 0)
            economic = float(st.get('realizedCashUsd', 0) or 0) + float(st.get('fundingUsd', 0) or 0) + open_price_pnl
            mo = self.mm_markout(sym) if strat == 'mm' else {'avg30Bps': 0, 'avg120Bps': 0, 'count30': 0, 'count120': 0}
            rows.append({
                'symbol': sym, 'strategy': strat, **st,
                'openNotionalUsd': open_notional, 'openPricePnlUsd': open_price_pnl,
                'economicNetUsd': economic, 'netEdgeBps': economic / volume * 10000 if volume else 0,
                'makerPct': float(st.get('makerVolumeUsd', 0) or 0) / volume * 100 if volume else 0,
                'avgMarkout30Bps': mo.get('avg30Bps', 0), 'avgMarkout120Bps': mo.get('avg120Bps', 0),
                'markoutCount30': mo.get('count30', 0), 'markoutCount120': mo.get('count120', 0),
                'cooldownUntil': float((self.state.get('symbolCooldowns') or {}).get(sym, 0) or 0),
            })
        return rows

    async def sync_now(self):
        """Refresh wallet/account state on demand; this never places or cancels orders."""
        if not self.wallet_store or not self.wallet_store.owner:
            self.log('info', 'Sync requested without a connected wallet')
            return {'connected': False, 'positions': 0, 'openOrders': 0}
        self.wallet_status = await self.wallet_store.status()
        account = (self.wallet_status or {}).get('account') or {}
        self._live_account_cache = {'at': time.time(), 'data': account}
        positions = len(account.get('positions') or [])
        raw_orders = [od.get('openOrder') if isinstance(od, dict) and isinstance(od.get('openOrder'), dict) else od for od in (account.get('openOrders') or [])]
        orders = len(raw_orders)
        entry_orders = [o for o in raw_orders if not (o or {}).get('reduceOnly') and (o or {}).get('orderType') != 'stop']
        protective = orders - len(entry_orders)
        pending_entry_usd = 0.0
        for o in entry_orders:
            try:
                pending_entry_usd += abs(float(o.get('size') if o.get('size') is not None else o.get('originalSize') or 0) * float(o.get('price') or 0))
            except Exception:
                pass
        self.log('info', f'Synced selected live account: {positions} positions, {len(entry_orders)} entry orders, {protective} protective orders')
        self.mark_dirty()
        return {'connected': True, 'positions': positions, 'openOrders': orders, 'entryOrders': len(entry_orders), 'protectiveOrders': protective, 'pendingEntryUsd': pending_entry_usd, 'equity': account.get('equity')}

    def public_state(self):
        self.update_day()
        eq = self.equity()
        gross = self.gross()
        unreal = self.unrealized()
        peak = float(self.state.get('peakEquityUsd') or eq)
        day_start = float(self.state.get('dayStartEquityUsd') or eq)
        positions = []
        for lot in self.state['lots']:
            m = self.mark(lot['symbol']) or float(lot['entry'])
            upnl = int(lot['side']) * (m - float(lot['entry'])) * float(lot['qty'])
            positions.append({**lot, 'mark': m, 'notional': abs(float(lot['qty'])) * m, 'unrealizedUsd': upnl + float(lot.get('funding', 0)), 'pricePnlUsd': upnl})
        pairs = []
        for p in self.state.get('pairs', []):
            gp, net, gr = self.pair_value(p)
            pairs.append({**p, 'priceFundingPnlUsd': gp, 'netAfterExitUsd': net, 'grossUsd': gr, 'liveCarryApr': self.funding_ann(p['short']) - self.funding_ann(p['long'])})
        volume = float(self.state.get('volumeTotalUsd', 0)) or 0
        cost_bps = float(self.state.get('feesUsd', 0)) / volume * 10000 if volume else 0
        markets = []
        scan_by_symbol = {x.get('symbol'): x for x in (self.scan_rows or [])}
        market_symbols = list(dict.fromkeys(list(self.selected) + [l.get('symbol') for l in self.state.get('lots', []) if l.get('symbol')]))
        for s in market_symbols:
            mk = self.market(s)
            bid, ask = self.best(s)
            t = mk.get('ticker') or {}
            markets.append({
                'symbol': s, 'mark': self.mark(s), 'bid': bid[0] if bid else None, 'ask': ask[0] if ask else None,
                'fundingApr': self.funding_ann(s), 'volume24hUsd': float(t.get('quoteVolume') or 0),
                'inventoryUsd': self.inventory_usd(s), 'quote': (mk.get('quote') or {}),
                'atrPct': float((mk.get('meta') or {}).get('atrPct') or 0),
                'volatilityBps': self.short_volatility_bps(s),
                'imbalance': self.imbalance(s),
                'signal': self.direction_signal(s),
                'blockedReason': self.blocked_reason(s),
                'scanRank': (scan_by_symbol.get(s) or {}).get('rank'),
                'scanScore': (scan_by_symbol.get(s) or {}).get('score'),
                'priceAction': (mk.get('meta') or {}).get('priceAction') or {},
                'timeframeScore': self.timeframe_score(s),
            })
        live_ready = self.live_ready()
        return {
            'ok': True,
            'mode': 'live' if live_ready else ('live-blocked' if self.config.get('liveTradingEnabled') else 'paper'),
            'time': now_ms(),
            'wsConnected': self.ws_connected,
            'lastError': self.last_error,
            'guards': {
                'news': self.news_guard.status() if self.news_guard else None,
                'newsBlocked': bool(self.news_guard and self.news_guard.blocked(self.config.get('newsBeforeMin', 20), self.config.get('newsAfterMin', 10), self.config.get('newsUsdOnly', True))) if self.config.get('newsGuardEnabled') else False,
            },
            'selected': self.selected,
            'config': self.config,
            'state': {
                **{k: self.state.get(k) for k in ['startedAt','dayKey','dayVolumeUsd','volumeTotalUsd','volumeMakerUsd','volumeTakerUsd','feesUsd','fundingUsd','realizedNetUsd','halted','paused','killSwitch','riskReason','executionErrors','liveRisk']},
                'equityUsd': eq,
                'startingEquityUsd': float(self.state.get('startingEquityUsd', 0)),
                'unrealizedUsd': unreal,
                'grossUsd': gross,
                'drawdownPct': (peak - eq) / peak * 100 if peak else 0,
                'dailyPnlUsd': eq - day_start,
                'dailyLossPct': (day_start - eq) / day_start * 100 if day_start else 0,
                'costBpsOfVolume': cost_bps,
                'economicCostUsd': -(float(self.state.get('realizedNetUsd', 0)) + unreal),
                'economicCostBpsOfVolume': (-(float(self.state.get('realizedNetUsd', 0)) + unreal) / volume * 10000) if volume else 0,
                'positions': positions,
                'pairs': pairs,
                'closedPairs': self.state.get('closedPairs', [])[-30:],
                'fills': self.state.get('fills', [])[-100:],
                'logs': self.state.get('logs', [])[-100:],
                'quotes': self.state.get('quotes', {}),
                'markets': markets,
                'scanOpportunities': (self.scan_rows or [])[:18],
                'strategyStats': self.strategy_stats_public(),
                'markoutRecent': self.state.get('markoutRecent', [])[-30:],
                'live': self.state.get('live', {}),
            }
        }
