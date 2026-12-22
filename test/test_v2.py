import asyncio
import time

import pytest
from aiohttp.test_utils import TestClient, TestServer
from bot import engine
from bot.balanced import Balanced
from bot.v2 import make_app


@pytest.fixture
def desk(tmp_path, monkeypatch):
    monkeypatch.setattr(engine, 'STATE_FILE', tmp_path/'state.json')
    e = Balanced()
    for s in ('BTC-USD', 'ETH-USD', 'SOL-USD'):
        e.update_ticker(s, {'markPrice': 100, 'quoteVolume': 5e6})
        e.market(s).update(bookAt=time.time(), book={'levels': [
            [{'px': 99.99, 'sz': 20}], [{'px': 100.01, 'sz': 20}]]})
    return e


def row(symbol='BTC-USD'):
    return dict(long=symbol, short='ETH-USD', expectedEvidenceZ=0.6,
                expectedEvidenceSamples=25, spreadSd=0.01, correlation=.9)


def test_select_and_cooldown(desk):
    first, second = row(), row('SOL-USD')
    first['expectedEvidenceZ'] = -1
    assert desk.select([first, second]) == second
    assert len(desk.decisions) == 2
    assert desk.select([first]) is None
    assert desk.decisions[0]['reason'] == 'Cooling down'


def test_cost_buffer(desk):
    assert 'buffer' in desk.assess(dict(row(), spreadSd=.001))
    assert 'evidence' in desk.assess(dict(row(), expectedEvidenceSamples=0))


def test_age_and_exposure(desk):
    desk.config['maxGrossUsd'] = 190
    r = desk.select([row()])
    assert r['target'] == 95
    desk.enter(r)
    assert desk.select([row('SOL-USD')]) is None
    desk.state['pairs'][0]['time'] -= 3600001
    desk.exits()
    s = desk.state
    assert not s['pairs'] and not s['lots']
    assert s['closedPairs'][0]['reason'] == 'Time limit'
    assert s['closedPairs'][0]['net'] == pytest.approx(s['realizedNetUsd'])
    assert s['feesUsd'] == pytest.approx(s['volumeTotalUsd'] * .00035)


def test_stale(desk):
    desk.market('BTC-USD')['bookAt'] -= 20
    assert 'Stale' in desk.assess(row())


def test_risk(desk):
    desk.enter(desk.select([row()]))
    desk.state['realizedNetUsd'] -= 90
    desk.tick()
    assert desk.state['halted']
    assert desk.state['pairs'] == []
    assert not desk.live_ready()


def test_auth(desk):
    with pytest.raises(ValueError):
        make_app('', desk)
    async def run():
        token = 't'*32
        async with TestClient(TestServer(make_app(token, desk, False))) as client:
            assert (await client.get('/healthz')).status == 200
            assert (await client.get('/api/state')).status == 401
            assert (await client.post('/api/resume')).status == 401
            headers = {'X-V2-Token': token}
            assert (await client.post('/api/config', headers=headers)).status == 404
            assert (await client.post('/api/pause', headers=headers)).status == 200
            assert (await (await client.get('/api/state', headers=headers)).json())['paused']
            assert (await client.post('/api/resume', headers=headers)).status == 200
            assert not desk.state['paused']
    asyncio.run(run())


def test_route_preserves_existing_service():
    import runpy
    from pathlib import Path
    deploy = runpy.run_path(str(Path(__file__).parents[1]/'deploy-v2.py'))
    original = 'volume.hellpunk.duckdns.org {\n    reverse_proxy bot:8091\n}\n'
    result = deploy['add_route'](original, 'volume-v2:8092')
    assert 'handle_path /v2/*' in result and 'reverse_proxy volume-v2:8092' in result
    assert 'reverse_proxy bot:8091' in result
    with pytest.raises(ValueError):
        deploy['add_route'](result, 'other:1234')


def test_manual_close_during_outage(desk):
    desk.enter(desk.select([row()]))
    desk.state.update(flattenPending=True, paused=True)
    desk.market('BTC-USD')['bookAt'] = 0
    desk.tick()
    assert desk.state['flattenPending'] and len(desk.state['lots']) == 2
    desk.market('BTC-USD')['bookAt'] = time.time()
    desk.tick()
    assert not desk.state['flattenPending'] and not desk.state['lots']


def test_gateway_requires_admin_and_limits_routes():
    from aiohttp import web
    from bot.paper_gateway import install

    async def offline(*_):
        await asyncio.Event().wait()

    async def run():
        for admin in ('', 'example'):
            app = web.Application()
            install(app, '/unused', admin, offline)
            async with TestClient(TestServer(app)) as client:
                page = await client.get('/v2')
                assert page.status == 200 and page.url.path == '/v2/'
                assert 'existing V1 dashboard login' in await page.text()
                assert (await client.get('/v2/api/state')).status == 401
                assert (await client.post('/v2/api/flatten?token=example')).status == 401
                assert (await client.post('/v2/api/unknown')).status == 404
                assert (await client.post('/v2/api/wallet/submit')).status == 404
    asyncio.run(run())
