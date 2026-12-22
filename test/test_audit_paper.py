import time
from unittest.mock import patch

import pytest
from bot import engine
from bot.audit_paper import AuditPaper, book_price, signed_evidence


@pytest.fixture
def desk(tmp_path, monkeypatch):
    monkeypatch.setattr(engine,'STATE_FILE',tmp_path/'state.json')
    e=AuditPaper()
    for s in ('BTC-USD','ETH-USD','SOL-USD'):
        e.update_ticker(s,{'markPrice':100,'quoteVolume':5e6})
        e.market(s).update(bookAt=time.time(),book={'levels':[
            [{'px':99.99,'sz':20}],[{'px':100.01,'sz':20}]]})
        last = int(time.time()//3600-1)*3600000
        e.market(s)['meta'].update(minNotional=5,closes1h=[100.]*100,
            auditHourlyBars={last-i*3600000:100. for i in range(100)})
    return e


def row():
    return dict(long='BTC-USD',short='ETH-USD',pairDefinition='BTC-USD/ETH-USD',
                beta=1.5,returnBeta=1.5,betaStable=True,longEnoughData=True,
                structuralBreak=False,correlation=.9,regimeMode='momentum')


def test_signed_negative_evidence(desk):
    with patch('bot.audit_paper.signed_evidence',return_value=[-.01]*20):
        assert 'Nonpositive' in desk.assess(row())


def test_dynamic_floor_and_beta_gross(desk):
    desk.config.update(maxGrossUsd=90,liveSpreadMinLegUsd=50)
    with patch('bot.audit_paper.signed_evidence',return_value=[.015]*20):
        r=row()
        assert desk.assess(r) is None
        assert r['target'] == pytest.approx(45,rel=.001)
        a,b=(x['qty']*x['price'] for x in r['plan'].values())
        assert b/a == pytest.approx(1.5,rel=.001)
        desk.enter(r)
        assert not desk.live_ready()
        assert len(desk.state['lots'])==2
        assert desk.assess(r)=='One-way symbol conflict'
        desk.state['pairs'][0]['time']-=3600001
        desk.exits()
        assert not desk.state['lots']
        assert desk.state['realizedNetUsd']==pytest.approx(desk.state['closedPairs'][0]['net'])


def test_cost_rejection(desk):
    with patch('bot.audit_paper.signed_evidence',return_value=[.00001]*20):
        assert 'buffer' in desk.assess(row())


def test_vwap():
    book={'levels':[[{'px':99,'sz':3}],[{'px':101,'sz':1},{'px':102,'sz':2}]]}
    assert book_price(book,1,2,0)==101.5
    assert book_price(book,1,4,0) is None


def test_guard(desk):
    r=row();r['structuralBreak']=True
    assert 'Unstable' in desk.assess(r)
    desk.market('BTC-USD')['bookAt']-=30
    assert 'Stale' in desk.assess(row())


def test_history_no_evidence():
    assert signed_evidence([100.]*100,[100.]*100,'momentum',1)==[]


def test_rank_by_after_cost_edge(desk):
    a=row()
    b=dict(a,long='SOL-USD',pairDefinition='SOL-USD/ETH-USD')
    def score(r):
        r.update(edge=1 if r is a else 2,auditScore=.01 if r is a else .02)
    with patch.object(desk,'assess',side_effect=score):
        assert desk.select([a,b]) is b


def test_invalid_alignment(desk):
    desk.market('ETH-USD')['meta']['auditHourlyBars'].pop(
        min(desk.market('ETH-USD')['meta']['auditHourlyBars']))
    assert 'Unaligned' in desk.assess(row())


def test_evidence_walk_forward_signed():
    # Artificial stable-beta relation with a sinusoidal residual. This checks
    # the actual estimator rather than mocking it; not a market backtest.
    import math
    b=[100*math.exp(i*.002) for i in range(500)]
    a=[100*math.exp(i*.003+.02*math.sin(i*.5)) for i in range(500)]
    events=signed_evidence(a,b,'mean-reversion',1)
    assert len(events)>=10
    assert all(math.isfinite(x) for x in events)
