"""Isolated V2 service. Only public market data and simulated fills."""
import asyncio
import hmac
import logging
import os
import time
from pathlib import Path

from aiohttp import web
from .balanced import Balanced
from .bulk import BulkPublic
from .config import DATA_DIR

PAGE = Path(__file__).resolve().parents[1] / 'static' / 'v2.html'


async def run(engine):
    async with BulkPublic() as api:
        async def scan():
            while True:
                await engine.scan(api)
                await asyncio.sleep(20)

        def status(up):
            engine.ws_connected = up
            if not up:
                for market in engine.markets.values():
                    if market.get('source') == 'ws':
                        market.pop('bookAt', None)
                        market.pop('book', None)

        symbols = sorted({p[k] for p in engine.configured_spread_pairs() for k in ('a', 'b')})
        async def snapshots():
            # Use the same REST rate limiter as the scanner if streaming stalls.
            while True:
                await asyncio.sleep(3)
                for s in symbols:
                    market = engine.market(s)
                    if time.time() - market.get('bookAt', 0) < 8:
                        continue
                    try:
                        started = time.time()
                        snap = await api.l2book(s)
                        if market.get('bookAt', 0) < started and snap.get('levels'):
                            market.update(book=snap, bookAt=started, source='rest')
                    except Exception as exc:
                        logging.warning('Snapshot %s: %s', s, exc)

        async with asyncio.TaskGroup() as group:
            group.create_task(scan())
            group.create_task(snapshots())
            group.create_task(api.stream(symbols, engine.handle_ws, status))
            while True:
                try:
                    engine.tick()
                    if time.time() - engine.last_save >= 5:
                        engine.save()
                except Exception:
                    logging.exception('Paper evaluation failed')
                    engine.state.update(paused=True, riskReason='Evaluation failed. Inspect service logs.')
                await asyncio.sleep(1)


def make_app(token, engine, online=True, page=PAGE):
    if len(token) < 24 or not token.isascii():
        raise ValueError('Use an independent ASCII admin token of at least 24 characters')

    @web.middleware
    async def protect(req, handler):
        if req.path not in ('/', '/healthz') and not hmac.compare_digest(
                req.headers.get('X-V2-Token', '').encode(), token.encode()):
            raise web.HTTPUnauthorized()
        response = await handler(req)
        response.headers.update({'Cache-Control': 'no-store', 'X-Frame-Options': 'DENY',
                                 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer'})
        return response

    app = web.Application(middlewares=[protect])

    async def index(req):
        return web.FileResponse(page)

    async def health(req):
        task = app.get('worker')
        return web.json_response({'version': 2, 'mode': 'paper', 'ws': engine.ws_connected,
                                  'ready': engine.scan_ready,
                                  'freshBooks': sum(engine.fresh(s) for s in engine.selected)},
                                 status=503 if task and task.done() else 200)

    async def snapshot(req):
        s = engine.state
        data = {k: s[k] for k in ('realizedNetUsd', 'dayVolumeUsd', 'volumeTotalUsd', 'feesUsd',
                                   'pairs', 'closedPairs', 'paused', 'halted', 'riskReason', 'fundingUsd')}
        data.update(fresh=sum(engine.fresh(s) for s in engine.selected), equity=engine.equity(), gross=engine.gross(), ws=engine.ws_connected,
                    status=engine.status, decisions=engine.decisions, error=engine.last_error,
                    auditRejections=s.get('auditRejections', {}),
                    logs=s['logs'][-30:], ready=engine.scan_ready, symbols=engine.selected,
                    scan=engine.last_scan, checks=engine.configured_spread_pairs())
        if getattr(engine, 'cost_first_research', False):
            volume = s['volumeTotalUsd']
            data.update(costFirstMetrics=s.get('costFirstMetrics', {}),
                        makerShare=s['volumeMakerUsd']/volume if volume else None,
                        realizedCostPer100k=-s['realizedNetUsd']*100000/volume if volume else None,
                        equityCostPer100k=(s['startingEquityUsd']-engine.equity())*100000/volume if volume else None)
        if getattr(engine,'edge',False):
            data.update(name='BULK Edge', mode='paper', liveReadiness=engine.live_readiness,
                        riskLimits=dict(capital=engine.config['paperEquityUsd'],
                            gross=engine.config['maxGrossUsd'], perSymbol=engine.config['maxPerSymbolUsd'],
                            dailyLossPct=engine.config['maxDailyLossPct'], drawdownPct=engine.config['maxDrawdownPct']),
                        news=engine.news_guard.status() if engine.news_guard else None,
                        pendingQuote=bool(engine.pending))
        return web.json_response(data)

    async def action(req):
        name = req.match_info['name']
        if name == 'resume':
            if engine.state['halted'] or engine.state.get('flattenPending'):
                raise web.HTTPConflict(text='Risk stop or pending close')
            engine.state.update(paused=False, riskReason=None)
        elif name in ('pause', 'flatten'):
            engine.state['paused'] = True
            if name == 'flatten':
                engine.state['flattenPending'] = True
        else:
            raise web.HTTPNotFound()
        engine.log('info', 'Paper control · ' + name)
        engine.save(force=True)
        return await snapshot(req)

    async def worker(app):
        task = app['worker'] = asyncio.create_task(run(engine))
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            engine.save(force=True)

    if online:
        app.cleanup_ctx.append(worker)
    app.router.add_get('/', index)
    app.router.add_get('/healthz', health)
    app.router.add_get('/api/state', snapshot)
    app.router.add_post('/api/{name}', action)
    return app


if __name__ == '__main__':
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if os.environ.get("V2_RESEARCH") in ("1", "cost-first"):
        from .audit_paper import AuditPaper
        if not os.environ.get('DATA_DIR') or DATA_DIR == Path('/data'):
            raise ValueError('V2_RESEARCH requires a separate explicit DATA_DIR')
        from .cost_first import CostFirstPaper
        variant = os.environ["V2_RESEARCH"]
        desk = CostFirstPaper() if variant == "cost-first" else AuditPaper()
        if (DATA_DIR/'paper-state.json').exists() and (not desk.state.get('auditResearch') or desk.state.get('auditVariant', '1') != variant):
            raise ValueError('Research cannot reuse existing baseline/live state')
        desk.state['auditResearch'] = True
        desk.state['auditVariant'] = variant
        desk.save(force=True)
    else:
        desk = Balanced()
    web.run_app(make_app(os.environ['V2_TOKEN'], desk),
                host=os.getenv('HOST', '0.0.0.0'), port=int(os.getenv('PORT', 8092)))
