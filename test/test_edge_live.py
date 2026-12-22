import asyncio
import json
import pytest
from bot.edge_live import LiveLifecycle, ReconciliationRequired


class FakeVenue:
    offline_test_venue=True
    account='edge'
    def __init__(self):
        self.pos={}
        self.orders=[]
        self.calls=[]
        self.fail=False
    async def account_snapshot(self):
        return {'accountPubkey':'edge','accountType':'subaccount','positions':list(self.pos.values()),
                'openOrders':self.orders.copy(),'equity':1000,'available':1000}
    async def place_limit(self,s,buy,qty,px,**kw):
        self.calls.append(('limit',s,qty,kw))
        if self.fail: raise TimeoutError()
        if kw['tif']=='ALO':
            self.orders=[{'orderId':'1'}]
        else:
            self.pos[s]=dict(symbol=s,size=qty if buy else -qty,mark=px,entry=px)
        return {'ok':True,'orderId':'1'}
    async def order_status(self,s,oid):
        return {'state':'resting' if self.orders else 'terminal'}
    async def cancel(self,s,oid):
        self.calls.append(('cancel',s,oid))
        self.orders=[]
        return {'ok':True}
    async def place_market(self,s,buy,qty,**kw):
        self.calls.append(('market',s,qty,kw))
        assert kw['reduce_only']
        self.pos.pop(s)
        return {'ok':True}


def plan():
    return dict(long='BTC',short='ETH',edge=.1,
                plan={'BTC':dict(side=1,qty=1,price=100),'ETH':dict(side=-1,qty=1.5,price=100)},
                makerPlan=dict(symbol='BTC',price=100))


def test_live_release_lock(tmp_path):
    with pytest.raises(PermissionError):
        LiveLifecycle(FakeVenue(),tmp_path/'journal.json','edge','devin')
    with pytest.raises(ValueError):
        LiveLifecycle(FakeVenue(),tmp_path/'journal.json','edge','edge',simulation=True)


def test_live_mock_partial_and_reduce_only(tmp_path):
    async def run():
        v=FakeVenue()
        x=LiveLifecycle(v,tmp_path/'journal.json','edge','devin',simulation=True)
        await x.begin(plan(),risk_ok=True)
        assert v.calls[0][3]['tif']=='ALO'
        v.pos['BTC']=dict(symbol='BTC',size=.5,mark=100,entry=100)
        r=await x.cancel_and_hedge(lambda s,side,usd:(usd/100,100),risk_ok=True)
        assert r=='hedged'
        assert v.pos['ETH']['size']==pytest.approx(-.75)
        assert v.calls[1][0]=='cancel'
        await x.close()
        assert not v.pos and x.state['phase']=='idle'
        assert all(c[3]['reduce_only'] for c in v.calls if c[0]=='market')
    asyncio.run(run())


def test_live_timeout_no_retry(tmp_path):
    async def run():
        v=FakeVenue(); v.fail=True
        p=tmp_path/'journal.json'
        x=LiveLifecycle(v,p,'edge','devin',simulation=True)
        with pytest.raises(ReconciliationRequired):
            await x.begin(plan(),risk_ok=True)
        assert json.loads(p.read_text())['phase']=='unknown'
        y=LiveLifecycle(v,p,'edge','devin',simulation=True)
        with pytest.raises(ReconciliationRequired):
            await y.begin(plan(),risk_ok=True)
        assert len(v.calls)==1
    asyncio.run(run())


def test_live_no_fill_no_hedge(tmp_path):
    async def run():
        v=FakeVenue()
        x=LiveLifecycle(v,tmp_path/'journal.json','edge','devin',simulation=True)
        await x.begin(plan(),risk_ok=True)
        assert await x.cancel_and_hedge(lambda *_:pytest.fail('unexpected hedge'),risk_ok=True)=='unfilled'
        assert len(v.calls)==2 and not v.pos
    asyncio.run(run())
