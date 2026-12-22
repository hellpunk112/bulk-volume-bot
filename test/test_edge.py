import asyncio
import json
import time
from pathlib import Path
from unittest.mock import patch

import pytest
from aiohttp.test_utils import TestClient, TestServer
from bot import config, engine
from bot.edge import EdgePaper, edge_app, open_instance, live_preflight, MARKER
from bot.news import NewsGuard

@pytest.fixture
def desk(tmp_path,monkeypatch):
    monkeypatch.setattr(config,'DATA_DIR',config.DATA_DIR)
    monkeypatch.setattr(config,'CONFIG_FILE',config.CONFIG_FILE)
    monkeypatch.setattr(engine,'STATE_FILE',engine.STATE_FILE)
    path,lock=open_instance(tmp_path/'bulk-edge-data')
    d=EdgePaper(path)
    yield d
    lock.close()


def test_isolated_capital_risk(desk):
    assert desk.equity()==1000
    assert desk.config['maxGrossUsd']==800
    assert desk.config['maxPerSymbolUsd']==200
    assert desk.config['maxDailyLossPct']==1
    assert desk.config['maxDrawdownPct']==5
    assert not desk.live_ready()
    assert not desk.update_config({'liveTradingEnabled':True})
    desk.state['realizedNetUsd']=-11
    desk.tick()
    assert desk.state['halted']
    assert not desk.live_ready()


def test_nonempty_and_alias_refused(tmp_path):
    path=tmp_path/'bulk-edge-data'
    path.mkdir(mode=0o700)
    (path/'wallet.json').write_text('{}')
    with pytest.raises(ValueError,match='Foreign'):
        open_instance(path)
    (path/'wallet.json').unlink()
    (path/'paper-state.json').write_text('{}')
    with pytest.raises(ValueError,match='unmarked'):
        open_instance(path)
    with pytest.raises(ValueError):
        open_instance(Path('/data'))
    link=tmp_path/'elsewhere'
    link.symlink_to(path,target_is_directory=True)
    with pytest.raises(ValueError):
        open_instance(link)


def test_lock_and_corrupt_state(tmp_path):
    path,lock=open_instance(tmp_path/'bulk-edge-data')
    with pytest.raises(BlockingIOError):
        open_instance(path)
    lock.close()
    (path/'.edge-instance').write_text(MARKER)
    (path/'paper-state.json').write_text('{')
    with pytest.raises(ValueError):
        open_instance(path)


def test_persistence_and_news(desk):
    assert desk.blocked_reason()=='News feed not configured'
    desk.news_guard=NewsGuard()
    desk.news_guard.last_fetch=time.time()
    assert desk.blocked_reason() is None
    desk.news_guard.last_error='offline'
    assert desk.blocked_reason()=='News feed stale or unavailable'
    desk.state['realizedNetUsd']=-3
    desk.save(force=True)
    state=json.loads(engine.STATE_FILE.read_text())
    assert state['edgeInstance']==MARKER and state['realizedNetUsd']==-3


def test_dashboard_auth_and_no_live_route(desk):
    async def run():
        async with TestClient(TestServer(edge_app(desk,'x'*32,online=False))) as client:
            p=await client.get('/')
            assert 'BULK Edge' in await p.text()
            assert (await client.get('/api/state')).status==401
            h={'X-V2-Token':'x'*32}
            response=await client.get('/api/state',headers=h)
            data=await response.json()
            assert data['mode']=='paper'
            assert data['liveReadiness']['state']=='locked'
            assert data['riskLimits']['capital']==1000
            assert (await client.post('/api/live',headers=h)).status==404
            assert (await client.post('/api/config',headers=h)).status==404
            assert (await client.post('/api/pause',headers=h)).status==200
            assert (await client.post('/api/flatten',headers=h)).status==200
    asyncio.run(run())


def test_live_preflight_same_account():
    async def run():
        with patch('bot.edge.full_account') as account:
            result=await live_preflight('1'*32,'1'*32,'1'*32,None)
            assert result['state']=='locked'
            assert not result['checks']['distinctPublicAccounts']
            account.assert_not_called()
    asyncio.run(run())


def test_good_preflight_never_unlocks():
    async def run():
        master,selected,devin=('1'*32,'1'*31+'2','1'*31+'3')
        snapshot={'margin':{'totalMargin':1000,'availableMargin':1000},
                  'positions':[],'openOrders':[],'subAccounts':[{'pubkey':selected}]}
        with patch('bot.edge.full_account',side_effect=[snapshot,snapshot]):
            result=await live_preflight(master,selected,devin,None)
        assert result['preflightPassed']
        assert result['state']=='locked'
    asyncio.run(run())
