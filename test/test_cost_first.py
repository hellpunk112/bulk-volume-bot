import time
from unittest.mock import patch

import pytest
from bot import engine
from bot.cost_first import CostFirstPaper, half_life
from bot.audit_paper import now_ms
from test_audit_paper import row


@pytest.fixture
def desk(tmp_path,monkeypatch):
    monkeypatch.setattr(engine,'STATE_FILE',tmp_path/'state.json')
    e=CostFirstPaper()
    e.state.update(running=True,halted=False)
    e.config.update(maxGrossUsd=90,enabled=True,liveSpreadMinLegUsd=50,makerFeeBps=0,slippageBps=1)
    for s in ('BTC-USD','ETH-USD'):
        e.update_ticker(s,{'markPrice':100,'quoteVolume':5e6})
        e.market(s).update(bookAt=time.time(),book={'levels':[
            [{'px':99.99,'sz':20}],[{'px':100.01,'sz':20}]]})
        e.market(s)['meta'].update(minNotional=5,closes1h=[100.]*100)
    return e


def quote(desk):
    r=row()
    with patch.object(desk,'estimate',return_value=(.01,20,15)):
        assert desk.assess(r) is None
        desk.enter(r)
    assert desk.pending
    desk.pending['created']-=100
    return desk.pending


def print_at(desk,p,qty,ts=None,side=None):
    leg=p['row']['plan'][p['symbol']]
    desk.check_maker_fill(p['symbol'],dict(px=p['price'],sz=qty,time=ts or now_ms(),
                          side=side or ('sell' if leg['side']>0 else 'buy')))


def test_queue_and_partial_hedge(desk):
    p=quote(desk)
    assert not desk.state['fills']
    ts=now_ms()
    print_at(desk,p,10,ts)
    print_at(desk,p,10,ts)
    assert p['ahead']==10
    assert not desk.state['fills']
    print_at(desk,p,10.2,ts+1)
    assert desk.pending is None
    assert len(desk.state['lots'])==2
    assert not desk.state['pairs'][0]['orphan']
    assert sum(x['maker'] for x in desk.state['fills'])==1
    assert desk.gross()<=90
    assert desk.state['fills'][0]['fee']==0
    desk.exits('Test close')
    assert not desk.state['lots']
    assert desk.state['closedPairs'][0]['net']==pytest.approx(desk.state['realizedNetUsd'])


def test_stale_hedge_rescue(desk):
    p=quote(desk)
    hedge=next(s for s in p['row']['plan'] if s!=p['symbol'])
    desk.market(hedge)['bookAt']-=30
    print_at(desk,p,21)
    assert desk.state['pairs'][0]['orphan']
    assert len(desk.state['lots'])==1
    desk.exits()
    assert not desk.state['lots']
    assert desk.metrics['hedgeFailures']==1


def test_invalid_print_and_cancel(desk):
    p=quote(desk)
    print_at(desk,p,100,p['created']-1)
    print_at(desk,p,100,side='unknown')
    assert not desk.state['fills']
    p['created']-=31000
    print_at(desk,p,100)
    assert desk.pending is None
    assert not desk.state['fills']


def test_breakeven_gate(desk):
    with patch.object(desk,'estimate',return_value=(.000001,20,5)):
        assert 'buffer' in desk.assess(row())
    assert desk.net_floor(10)==0
    assert desk.hold_limit(dict(net=-.1,horizonMinutes=5))==3600000
    assert desk.hold_limit(dict(net=0,horizonMinutes=5))==300000


def test_half_life():
    import math
    b=[100*math.exp(i*.001) for i in range(100)]
    a=[x*math.exp(.05*.8**i) for i,x in enumerate(b)]
    assert half_life(a,b,1)==pytest.approx(-math.log(2)/math.log(.8))


def test_fast_validation_declines_negative_holdout(desk):
    import math
    last=int(now_ms()//300000-1)*300000
    ts=[last-(419-i)*300000 for i in range(420)]
    b=[100*math.exp(i*.001) for i in range(420)]
    a=[100*math.exp(i*.0015+.002*math.sin(i*.5)) for i in range(420)]
    a[-1]*=.99
    for s,vals in zip(('BTC-USD','ETH-USD'),(a,b)):
        desk.market(s)['meta']['auditFastBars']=dict(zip(ts,vals))
    r=dict(row(),regimeMode='mean-reversion')
    with patch('bot.cost_first.signed_evidence',side_effect=lambda a,*args,**kwargs: ([.01]*20 if len(a)>200 else [-.01]*20)):
        assert desk.estimate(r,['BTC-USD','ETH-USD'],'mean-reversion',1)=='No positive fast-horizon evidence'
