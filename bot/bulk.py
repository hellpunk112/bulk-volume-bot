import asyncio
import json
import time
from collections import deque

import aiohttp

REST = 'https://mainnet-api1.bulk.trade/api/v1'
WS = 'wss://mainnet-ws1.bulk.trade'
UA = {'User-Agent': 'bulk-volume-bot/0.1 (+paper trading)'}


class BulkPublic:
    def __init__(self, rest=REST, ws=WS):
        self.rest = rest
        self.ws_url = ws
        self._lock = asyncio.Lock()
        self._last_req = 0.0
        self.session = None

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(headers=UA, trust_env=True)
        return self

    async def __aexit__(self, *args):
        if self.session:
            await self.session.close()

    async def get(self, path, retries=4):
        if self.session is None:
            self.session = aiohttp.ClientSession(headers=UA, trust_env=True)
        last = None
        for attempt in range(retries):
            async with self._lock:
                wait = max(0.0, 0.55 - (time.monotonic() - self._last_req))
                if wait:
                    await asyncio.sleep(wait)
                self._last_req = time.monotonic()
            try:
                async with self.session.get(self.rest + path, timeout=aiohttp.ClientTimeout(total=12)) as r:
                    text = await r.text()
                    if r.status == 429 or r.status >= 500:
                        last = f'BULK HTTP {r.status}'
                        await asyncio.sleep(1.5 * (attempt + 1))
                        continue
                    if r.status >= 400:
                        raise RuntimeError(f'BULK {path} HTTP {r.status}: {text[:120]}')
                    return json.loads(text)
            except (asyncio.TimeoutError, aiohttp.ClientError) as e:
                last = str(e)
                await asyncio.sleep(1.0 * (attempt + 1))
        raise RuntimeError(last or 'BULK request failed')

    async def markets(self):
        body = await self.get('/exchangeInfo')
        rows = body if isinstance(body, list) else body.get('markets', [])
        return [m for m in rows if m.get('status') == 'TRADING' and m.get('symbol')]

    async def ticker(self, symbol):
        return await self.get('/ticker/' + symbol)

    async def l2book(self, symbol):
        return await self.get('/l2book?type=l2book&coin=' + symbol)

    async def klines(self, symbol, interval='1h', start=0):
        q = f'/klines?symbol={symbol}&interval={interval}'
        if start:
            q += f'&startTime={int(start)}'
        return await self.get(q)

    async def stream(self, symbols, on_event, status=None):
        """Reconnecting market-data websocket. on_event(type, data) is async."""
        subs = []
        for s in symbols:
            subs.extend([
                {'type': 'ticker', 'symbol': s},
                {'type': 'trades', 'symbol': s},
                {'type': 'l2Snapshot', 'symbol': s},
                {'type': 'l2Delta', 'symbol': s},
            ])
        backoff = 1
        while True:
            try:
                if self.session is None or self.session.closed:
                    self.session = aiohttp.ClientSession(headers=UA, trust_env=True)
                async with self.session.ws_connect(self.ws_url, heartbeat=25, timeout=15) as ws:
                    if status:
                        status(True)
                    backoff = 1
                    await ws.send_json({'method': 'subscribe', 'subscription': subs})
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                body = json.loads(msg.data)
                            except Exception:
                                continue
                            typ = body.get('type')
                            if typ in ('ticker', 'trades', 'l2Snapshot', 'l2Delta'):
                                await on_event(typ, body.get('data') or {})
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if status:
                status(False)
            await asyncio.sleep(backoff)
            backoff = min(20, backoff * 2)


def apply_l2_delta(book, delta):
    if not delta or delta.get('updateType') == 'snapshot' or not book:
        return delta
    lv = delta.get('levels') or [[], []]
    cur = book.get('levels') or [[], []]
    out_levels = []
    for side in (0, 1):
        rows = {}
        if len(cur) > side:
            for x in cur[side]:
                rows[float(x.get('px', 0))] = {'px': float(x.get('px', 0)), 'sz': float(x.get('sz', 0)), 'n': int(x.get('n', 0) or 0)}
        if len(lv) > side:
            for x in lv[side]:
                px = float(x.get('px', 0))
                sz = float(x.get('sz', 0))
                if px <= 0:
                    continue
                if sz <= 0:
                    rows.pop(px, None)
                else:
                    rows[px] = {'px': px, 'sz': sz, 'n': int(x.get('n', 0) or 0)}
        vals = [x for x in rows.values() if x['sz'] > 0]
        vals.sort(key=lambda x: x['px'], reverse=(side == 0))
        out_levels.append(vals[:80])
    out = dict(book)
    out.update({k: v for k, v in delta.items() if k != 'levels'})
    out['levels'] = out_levels
    return out


def levels(book):
    lv = book.get('levels') or [[], []]
    bids, asks = [], []
    if len(lv) > 0:
        bids = [(float(x.get('px', 0)), float(x.get('sz', 0))) for x in lv[0] if float(x.get('px', 0)) > 0 and float(x.get('sz', 0)) > 0]
    if len(lv) > 1:
        asks = [(float(x.get('px', 0)), float(x.get('sz', 0))) for x in lv[1] if float(x.get('px', 0)) > 0 and float(x.get('sz', 0)) > 0]
    return bids, asks


def mid(book):
    bids, asks = levels(book)
    if bids and asks:
        return (bids[0][0] + asks[0][0]) / 2
    return None


def microprice(book):
    bids, asks = levels(book)
    if not bids or not asks:
        return mid(book)
    bp, bs = bids[0]
    ap, asz = asks[0]
    den = bs + asz
    if den <= 0:
        return (bp + ap) / 2
    return (bp * asz + ap * bs) / den
