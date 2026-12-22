import time
from unittest.mock import patch
import pytest
from bot.edge import EdgePaper, open_instance
from bot import config, engine
from bot.news import NewsGuard
from bot.audit_paper import now_ms
from test_audit_paper import row


def test_paper_full_cycle_and_restart(tmp_path,monkeypatch):
    for obj,attr in [(config,'DATA_DIR'),(config,'CONFIG_FILE'),(engine,'STATE_FILE')]:
        monkeypatch.setattr(obj,attr,getattr(obj,attr))
    path,lock=open_instance(tmp_path/'bulk-edge-data')
    try:
        desk=EdgePaper(path)
        desk.news_guard=NewsGuard()
        desk.news_guard.last_fetch=time.time()
        desk.ws_connected=True
        for s in ('BTC-USD','ETH-USD'):
            desk.update_ticker(s,{'markPrice':100,'quoteVolume':5e6})
            desk.market(s).update(bookAt=time.time(),book={'levels':[
                [{'px':99.99,'sz':20}],[{'px':100.01,'sz':20}]]})
            desk.market(s)['meta'].update(minNotional=5,closes1h=[100.]*100)
        with patch.object(desk,'estimate',return_value=(.01,20,15)):
            candidate=desk.select([row()])
            assert candidate
            desk.enter(candidate)
        p=desk.pending
        p['created']-=100
        leg=p['row']['plan'][p['symbol']]
        side='sell' if leg['side']>0 else 'buy'
        assert desk.state['volumeTotalUsd']==0
        desk.check_maker_fill(p['symbol'],dict(px=p['price'],sz=p['ahead']+leg['qty'],time=now_ms(),side=side))
        assert len(desk.state['lots'])==2
        assert desk.gross()<=800
        assert not desk.live_ready()
        desk.exits('Synthetic close')
        desk.save(force=True)
        volume=desk.state['volumeTotalUsd']
        net=desk.state['realizedNetUsd']
        assert volume>0 and not desk.state['lots']
    finally:
        lock.close()
    path,lock=open_instance(path)
    try:
        restored=EdgePaper(path)
        assert restored.state['volumeTotalUsd']==pytest.approx(volume)
        assert restored.state['realizedNetUsd']==pytest.approx(net)
        assert not restored.state['lots'] and not restored.live_ready()
    finally:
        lock.close()
