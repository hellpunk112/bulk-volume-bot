import asyncio
import os
import time
from pathlib import Path

from aiohttp import web, ClientSession

from .bulk import BulkPublic
from .config import DATA_DIR
from .engine import PaperEngine
from .wallet import WalletStore, weekly_volume_window, summarize_fill_volume
from .live import LiveTrader
from .news import NewsGuard

ROOT = Path(__file__).resolve().parent.parent
STATIC = ROOT / 'static'


def token_ok(req):
    required = os.environ.get('ADMIN_TOKEN', '') or os.environ.get('ADMIN_PASSWORD', '')
    if not required:
        return True
    return req.headers.get('x-admin-token') == required or req.query.get('token') == required


async def state(req):
    out = req.app['engine'].public_state()
    wallet = dict(req.app['engine'].wallet_status or {'connected': False, 'authorized': False})
    cached = ((req.app['engine']._live_account_cache or {}).get('data') or None)
    if cached and wallet.get('connected'):
        wallet['account'] = cached
    out['wallet'] = wallet
    return web.json_response(out)


async def config(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    try:
        patch = await req.json()
    except Exception:
        return web.json_response({'ok': False, 'error': 'bad json'}, status=400)
    ok = req.app['engine'].update_config(patch)
    return web.json_response({'ok': ok, 'config': req.app['engine'].config})



async def wallet_prepare(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    try:
        body = await req.json()
        out = req.app['wallet'].prepare(str(body.get('owner') or ''), bool(body.get('revoke')))
        return web.json_response({'ok': True, **out})
    except Exception as e:
        return web.json_response({'ok': False, 'error': str(e)}, status=400)


async def wallet_submit(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    try:
        body = await req.json()
        out = await req.app['wallet'].submit(str(body.get('id') or ''), str(body.get('signature') or ''))
        req.app['engine'].wallet_status = await req.app['wallet'].status()
        return web.json_response(out)
    except Exception as e:
        return web.json_response({'ok': False, 'error': str(e)}, status=400)


async def accounts(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    wallet = req.app['wallet']
    if not wallet.connected:
        return web.json_response({'ok': False, 'error': 'connect a wallet first'}, status=409)
    master = await wallet.account_for(wallet.owner)
    if master.get('error'):
        return web.json_response({'ok': False, 'error': 'BULK account lookup failed: ' + master['error']}, status=502)
    subs = master.get('subAccounts') or []
    rows = [{'pubkey': wallet.owner, 'name': 'Master', 'master': True}]
    for x in subs:
        pk = x.get('pubkey')
        rows.append({'pubkey': pk, 'name': x.get('name') or (pk[:4] + '…' + pk[-4:]), 'master': False})
    return web.json_response({
        'ok': True,
        'master': wallet.owner,
        'current': wallet.trading_account,
        'tradingAccount': wallet.trading_account,
        'accounts': rows,
    })


async def wallet_account(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    wallet = req.app['wallet']
    eng = req.app['engine']
    if not wallet.connected:
        return web.json_response({'ok': False, 'error': 'connect a wallet first'}, status=409)
    try:
        body = await req.json()
        pk = str(body.get('pubkey') or '').strip()
        if pk == wallet.owner:
            pk = ''
        if pk:
            master = await wallet.account_for(wallet.owner)
            valid = {x.get('pubkey') for x in (master.get('subAccounts') or [])}
            if pk not in valid:
                return web.json_response({'ok': False, 'error': 'that is not a sub-account of the connected master wallet'}, status=400)
        lp = (eng.live_state().get('pace') or {})
        if eng.config.get('liveTradingEnabled') and lp.get('phase') not in (None, 'idle'):
            return web.json_response({'ok': False, 'error': 'wait for the active live paced round-trip or flatten it before switching accounts'}, status=409)
        # Cancel/resting live-MM orders on the previously selected account before switching.
        if (eng.live_state().get('mm') or {}) and eng.live_trader:
            await eng.stop_live_mm()
        wallet.set_sub_account(pk)
        for row in (eng.live_state().get('mm') or {}).values():
            row['posQty'] = None
        eng.live_state()['leverageSet'] = {}
        eng._live_account_cache = {'at': 0, 'data': None}
        eng.wallet_status = await wallet.status()
        eng.log('info', 'Live trading account switched to ' + ('sub-account ' + pk[:4] + '…' + pk[-4:] if pk else 'master account'))
        return web.json_response({'ok': True, 'tradingAccount': wallet.trading_account})
    except Exception as e:
        return web.json_response({'ok': False, 'error': str(e)}, status=400)



async def wallet_disconnect(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    req.app['wallet'].disconnect()
    req.app['engine'].wallet_status = await req.app['wallet'].status()
    return web.json_response({'ok': True})


async def weekly_volume(req):
    wallet = req.app['wallet']
    if not wallet.connected:
        return web.json_response({'ok': True, 'connected': False, 'message': 'Connect the owner wallet to total master and sub-account volume.'})
    cache = req.app['weekly_volume_cache']
    lock = req.app['weekly_volume_lock']
    now = time.time()
    owner = wallet.owner
    cached = cache.get('data')
    if cached and cached.get('owner') == owner and now - float(cache.get('at') or 0) < 60:
        out = dict(cached)
        out['cached'] = True
        return web.json_response(out)
    async with lock:
        now = time.time()
        cached = cache.get('data')
        if cached and cached.get('owner') == owner and now - float(cache.get('at') or 0) < 60:
            out = dict(cached)
            out['cached'] = True
            return web.json_response(out)
        master = await wallet.account_for(owner)
        if master.get('error'):
            if cached and cached.get('owner') == owner:
                out = dict(cached)
                out['stale'] = True
                out['refreshError'] = 'BULK account lookup failed'
                return web.json_response(out)
            return web.json_response({'ok': False, 'connected': True, 'error': 'BULK account lookup failed: ' + master['error']}, status=502)
        accounts = [{'pubkey': owner, 'name': 'Master', 'master': True}]
        for x in master.get('subAccounts') or []:
            pk = x.get('pubkey')
            if pk:
                accounts.append({'pubkey': pk, 'name': x.get('name') or (pk[:4] + '…' + pk[-4:]), 'master': False})
        start, end = weekly_volume_window()
        start_ns = int(start.timestamp() * 1e9)
        end_ns = int(end.timestamp() * 1e9)
        rows = []
        total = maker_total = taker_total = 0.0
        fill_count = 0
        for idx, acct in enumerate(accounts):
            if idx:
                await asyncio.sleep(0.65)  # BULK REST is sensitive to rapid bursts.
            row = dict(acct)
            try:
                fills = await wallet.account_fills_for(acct['pubkey'])
                stats = summarize_fill_volume(fills, acct['pubkey'], start_ns, end_ns)
                row.update(stats)
                total += stats['volumeUsd']
                maker_total += stats['makerVolumeUsd']
                taker_total += stats['takerVolumeUsd']
                fill_count += stats['fills']
            except Exception as e:
                row.update({'volumeUsd': 0.0, 'makerVolumeUsd': 0.0, 'takerVolumeUsd': 0.0, 'fills': 0, 'error': str(e)[:140]})
            rows.append(row)
        out = {
            'ok': True,
            'connected': True,
            'owner': owner,
            'weekStartMs': int(start.timestamp() * 1000),
            'weekEndMs': int(end.timestamp() * 1000),
            'nextDistributionMs': int(end.timestamp() * 1000),
            'timezone': 'Asia/Kathmandu',
            'totalVolumeUsd': total,
            'makerVolumeUsd': maker_total,
            'takerVolumeUsd': taker_total,
            'fills': fill_count,
            'accounts': rows,
            'updatedAtMs': int(time.time() * 1000),
        }
        cache['data'] = out
        cache['at'] = time.time()
        return web.json_response(out)


async def action(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    eng = req.app['engine']
    name = req.match_info['name']
    if name == 'pause':
        eng.state['paused'] = True; eng.log('info', 'Bot paused')
    elif name == 'resume':
        if not eng.config.get('enabled'):
            eng.update_config({'enabled': True})
        eng.state['paused'] = False; eng.state['halted'] = False; eng.state['killSwitch'] = False; eng.state['riskReason'] = None; eng.log('info', 'Bot resumed')
    elif name == 'kill':
        eng.state['killSwitch'] = True; eng.log('risk', 'Kill switch enabled')
        if eng.config.get('liveTradingEnabled'):
            await eng.live_flatten()
    elif name == 'flatten':
        eng.flatten()
        if eng.config.get('liveTradingEnabled'):
            await eng.live_flatten()
    elif name == 'sync':
        out = await eng.sync_now()
        eng.mark_dirty(); eng.save(force=True)
        return web.json_response({'ok': True, **out})
    elif name == 'reset':
        eng.reset()
    else:
        return web.json_response({'ok': False, 'error': 'unknown action'}, status=404)
    eng.mark_dirty(); eng.save(force=True)
    return web.json_response({'ok': True})


async def spread_close(req):
    if not token_ok(req):
        return web.json_response({'ok': False, 'error': 'bad admin token'}, status=401)
    eng = req.app['engine']
    try:
        body = await req.json()
    except Exception:
        body = {}
    ok, message = eng.request_live_spread_close(body.get('pairId'))
    if ok:
        eng.mark_dirty(); eng.save(force=True)
    return web.json_response({'ok': ok, 'message': message}, status=200 if ok else 404)


async def health(req):
    eng = req.app['engine']
    mode = 'live' if eng.live_ready() else ('live-blocked' if eng.config.get('liveTradingEnabled') else 'paper')
    return web.json_response({'ok': True, 'mode': mode, 'ws': eng.ws_connected})


async def index(req):
    return web.FileResponse(STATIC / 'index.html')


async def telegram_loop(app):
    last = 0
    token = os.environ.get('TELEGRAM_BOT_TOKEN', '')
    chat = os.environ.get('TELEGRAM_CHAT_ID', '')
    if not token or not chat:
        return
    async with ClientSession() as s:
        while True:
            try:
                logs = app['engine'].state.get('logs', [])
                rows = [x for x in logs if int(x.get('t', 0)) > last and x.get('level') in ('trade', 'risk', 'error')]
                for x in rows[-5:]:
                    last = max(last, int(x.get('t', 0)))
                    txt = 'BULK volume bot\n' + str(x.get('msg', ''))[:800]
                    await s.post(f'https://api.telegram.org/bot{token}/sendMessage', json={'chat_id': chat, 'text': txt}, timeout=8)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(5)



async def wallet_loop(app):
    while True:
        try:
            app['engine'].wallet_status = await app['wallet'].status()
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(12)

async def eval_loop(engine):
    while True:
        await engine.evaluate()
        await asyncio.sleep(1)


async def scan_loop(engine, api):
    # The startup scan is already running in its own task; give it time to mark
    # last_scan before this periodic loop first checks, avoiding duplicate scans.
    await asyncio.sleep(8)
    while True:
        await engine.scan(api)
        await asyncio.sleep(20)


async def stream_loop(engine, api):
    current = None
    task = None
    def status(ok):
        engine.ws_connected = ok
    while True:
        syms = set(engine.selected or engine.config.get('symbols') or [])
        for p in engine.state.get('pairs', []):
            syms.add(p.get('long')); syms.add(p.get('short'))
        for lot in engine.state.get('lots', []):
            syms.add(lot.get('symbol'))
        syms = sorted(x for x in syms if x)
        key = ','.join(syms)
        if syms and (task is None or task.done() or key != current):
            if task and not task.done():
                task.cancel()
            current = key
            task = asyncio.create_task(api.stream(syms, engine.handle_ws, status))
        await asyncio.sleep(3)


async def on_startup(app):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    app['api'] = BulkPublic()
    app['api'].session = ClientSession(headers={'User-Agent': 'bulk-volume-bot/0.1 (+paper trading)'})
    app['wallet'] = WalletStore()
    app['engine'] = PaperEngine()
    app['engine'].news_guard = NewsGuard(os.environ.get('NEWS_FEED_URL', 'http://host.docker.internal:8099/feed.xml'))
    app['engine'].wallet_store = app['wallet']
    app['engine'].live_trader = LiveTrader(app['wallet'])
    # Do not perform network account lookups before binding the web server. The
    # wallet loop refreshes authorization in the background; otherwise a slow BULK
    # REST response can leave the whole bot unreachable after a restart.
    app['engine'].wallet_status = {'connected': bool(app['wallet'].connected), 'authorized': None}
    # Do not block the web server (and therefore recovery/monitoring) behind the
    # deliberately slow initial REST scan. Existing state starts evaluating and the
    # websocket hydrates fresh marks/books while the scan completes in background.
    app['tasks'] = [
        asyncio.create_task(app['engine'].scan(app['api'], force=True)),
        asyncio.create_task(eval_loop(app['engine'])),
        asyncio.create_task(scan_loop(app['engine'], app['api'])),
        asyncio.create_task(wallet_loop(app)),
        asyncio.create_task(stream_loop(app['engine'], app['api'])),
        asyncio.create_task(telegram_loop(app)),
    ]


async def on_cleanup(app):
    for t in app.get('tasks', []):
        t.cancel()
    if app.get('engine'):
        app['engine'].save(force=True)
    if app.get('api') and app['api'].session:
        await app['api'].session.close()


def make_app():
    app = web.Application()
    app['weekly_volume_cache'] = {'at': 0, 'data': None}
    app['weekly_volume_lock'] = asyncio.Lock()
    app.router.add_get('/api/state', state)
    app.router.add_get('/api/weekly-volume', weekly_volume)
    app.router.add_post('/api/config', config)
    app.router.add_post('/api/wallet/prepare', wallet_prepare)
    app.router.add_post('/api/wallet/submit', wallet_submit)
    app.router.add_get('/api/accounts', accounts)
    app.router.add_post('/api/wallet/account', wallet_account)
    app.router.add_post('/api/wallet/disconnect', wallet_disconnect)
    app.router.add_post('/api/action/{name}', action)
    app.router.add_post('/api/spread/close', spread_close)
    app.router.add_get('/healthz', health)
    app.router.add_get('/', index)
    if os.environ.get('PAPER_V2_DIR'):
        from .paper_gateway import install
        install(app, os.environ['PAPER_V2_DIR'],
                os.environ.get('ADMIN_TOKEN') or os.environ.get('ADMIN_PASSWORD', ''))
    app.router.add_static('/', STATIC)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == '__main__':
    web.run_app(make_app(), host='0.0.0.0', port=int(os.environ.get('PORT', '8091')), print=None)
