"""Staged live order lifecycle for a future reviewed release.

Not registered by Edge's service, and not executable with the shipped release.
Tests use a fake venue. An authenticated LiveTrader adapter & private feed
validation must be completed before approval to activate.
"""
import json
import math
import os
from pathlib import Path

LIVE_RELEASE_APPROVED = False


class ReconciliationRequired(RuntimeError):
    pass


class LiveLifecycle:
    """Single durable intent journal; no blind retry after ambiguous response."""
    def __init__(self, venue, journal, account, devin_account, *, simulation=False):
        if simulation and getattr(venue,'offline_test_venue',False) is not True:
            raise PermissionError('Simulation requires an explicit offline test venue')
        if not simulation and not LIVE_RELEASE_APPROVED:
            raise PermissionError('Edge live execution release is locked')
        if not account or account == devin_account or not devin_account:
            raise ValueError('Dedicated, distinct account required')
        if venue.account != account:
            raise ValueError('Venue account does not match dedicated account')
        self.venue, self.account = venue, account
        self.path = Path(journal)
        if self.path.exists():
            self.state = json.loads(self.path.read_text())
            if self.state.get('account') != account or self.state.get('phase') not in ('idle','maker','open','unknown'):
                raise ReconciliationRequired('Foreign or invalid journal')
        else:
            self.state = {'account':account,'phase':'idle'}
        self.simulation = simulation

    def save(self, **patch):
        self.state.update(patch)
        tmp = self.path.with_suffix('.tmp')
        # File and directory fsync: intent is persisted before any order call.
        fd = os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_NOFOLLOW,0o600)
        with os.fdopen(fd,'w') as f:
            json.dump(self.state,f,allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp,self.path)
        fd=os.open(self.path.parent,os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)

    async def snapshot(self):
        snap = await self.venue.account_snapshot()
        if (not isinstance(snap,dict) or snap.get('accountPubkey')!=self.account
            or snap.get('accountType')!='subaccount' or
            not isinstance(snap.get('positions'),list) or not isinstance(snap.get('openOrders'),list)):
            raise ReconciliationRequired('Cannot verify dedicated-account snapshot')
        positions={}
        for row in snap['positions']:
            s=row.get('symbol')
            qty=float(row['size'])
            mark=float(row['mark'])
            if not s or not math.isfinite(qty) or not math.isfinite(mark) or mark<=0 or s in positions:
                raise ReconciliationRequired('Invalid or ambiguous position snapshot')
            if qty:
                positions[s]={'qty':qty,'mark':mark,'entry':float(row['entry'])}
        return snap,positions

    async def action(self, method, *args, **kwargs):
        # Pre-write unknown state. A crash or timeout never retries automatically.
        self.save(phase='unknown', pending=method)
        try:
            result=await getattr(self.venue,method)(*args,**kwargs)
        except Exception as exc:
            raise ReconciliationRequired('Ambiguous exchange response; inspect dedicated account') from exc
        if not isinstance(result,dict) or result.get('ok') is not True:
            raise ReconciliationRequired('Exchange acknowledgement missing')
        statuses=json.dumps(result.get('statuses') or []).lower()
        if any(x in statuses for x in ('reject','error','cancelled')):
            raise ReconciliationRequired('Order rejected; reconcile account')
        return result

    async def begin(self, plan, *, risk_ok):
        """Use only a fresh, cost-gated candidate; maker-first orders only."""
        if self.state['phase']!='idle' or not risk_ok:
            raise ReconciliationRequired('Not idle or risk gate not passed')
        snap,pos=await self.snapshot()
        if pos or snap['openOrders']:
            raise ReconciliationRequired('Dedicated account is not flat')
        eq=float(snap['equity'])
        if not math.isfinite(eq) or not 0<eq<=1000 or float(snap['available'])<800:
            raise ValueError('Capital preflight not met')
        legs=plan.get('plan') or {}
        maker=plan.get('makerPlan') or {}
        first=maker.get('symbol')
        if (len(legs)!=2 or set(legs)!={plan.get('long'),plan.get('short')}
                or first not in legs or legs[plan['long']]['side']!=1 or legs[plan['short']]['side']!=-1
                or not math.isfinite(float(plan.get('edge',-1))) or plan['edge']<0):
            raise ValueError('Invalid or negative-edge two-leg plan')
        gross=0
        for s,leg in legs.items():
            qty,px=float(leg['qty']),float(maker['price'] if s==first else leg['price'])
            if not math.isfinite(qty*px) or qty<=0 or px<=0 or qty*px>200:
                raise ValueError('Per-symbol exposure cap')
            gross+=qty*px
        if gross>min(800,eq):
            raise ValueError('Gross cap')
        leg=legs[first]
        self.save(plan=plan,first=first)
        result=await self.action('place_limit',first,leg['side']>0,leg['qty'],maker['price'],
                                 reduce_only=False,tif='ALO')
        # An explicit order id is required even when already filled.
        oid=result.get('orderId')
        if not oid:
            raise ReconciliationRequired('Maker order id missing')
        self.save(phase='maker',order_id=str(oid),pending=None)
        return oid

    async def cancel_and_hedge(self, hedge_quote, *, risk_ok):
        """Reconcile after the maker order has been canceled or fully executed.
        hedge_quote(symbol, side, requested USD) returns fresh executable qty/price.
        Only confirmed position size is used. No market order on a quote alone.
        """
        if self.state['phase']!='maker':
            raise ReconciliationRequired('Maker intent not confirmed')
        first,oid=self.state['first'],self.state['order_id']
        plan=self.state['plan']
        status=await self.venue.order_status(first,oid)
        if status.get('state')=='resting':
            await self.action('cancel',first,oid)
            status=await self.venue.order_status(first,oid)
        if status.get('state') not in ('filled','terminal'):
            self.save(phase='unknown',pending='cancel-reconcile')
            raise ReconciliationRequired('Maker terminal state not confirmed')
        snap,pos=await self.snapshot()
        if snap['openOrders'] or set(pos)-{first}:
            self.save(phase='unknown',pending='account-reconcile')
            raise ReconciliationRequired('Unexpected remaining orders or inventory')
        if not pos:
            self.save(phase='idle',pending=None)
            return 'unfilled'
        # Once maker terminal, persist the confirmed orphan before any hedge attempt.
        self.save(phase='open',pending=None)
        first_leg=plan['plan'][first]
        filled=pos[first]
        if (filled['qty']*first_leg['side']<=0 or abs(filled['qty'])>float(first_leg['qty'])*1.000001):
            self.save(phase='unknown',pending='unexpected-position')
            raise ReconciliationRequired('Unexpected maker position')
        hedge=next(s for s in plan['plan'] if s!=first)
        leg=plan['plan'][hedge]
        ratio=(leg['qty']*leg['price'])/(first_leg['qty']*first_leg['price'])
        amount=abs(filled['qty'])*filled['entry']*ratio
        if risk_ok and math.isfinite(amount) and filled['entry']>0:
            qty,px=hedge_quote(hedge,leg['side'],amount)
            if (math.isfinite(qty*px) and qty>0 and px>0 and
                    amount*.95<=qty*px<=min(amount,200) and
                    abs(filled['qty'])*filled['mark']+qty*px<=min(800,float(snap['equity']))):
                # Bounded IOC, not unbounded market order. Confirm actual inventory
                # before considering the pair open (venue TIF semantics still to validate).
                await self.action('place_limit',hedge,leg['side']>0,qty,px,
                                  reduce_only=False,tif='IOC')
                after,positions=await self.snapshot()
                if after['openOrders'] or set(positions)-{first,hedge}:
                    raise ReconciliationRequired('Unexpected hedge inventory/order')
                if (set(positions)=={first,hedge} and positions[hedge]['qty']*leg['side']>0
                        and qty*.99<=abs(positions[hedge]['qty'])<=qty*1.000001):
                    self.save(phase='open',pending=None)
                    return 'hedged'
                # A partially filled hedge is not silently accepted.
                self.save(phase='open',pending=None)
        await self.close()
        return 'rescued'

    async def close(self):
        """Reduce-only exits for known pair inventory, never any foreign symbol."""
        if self.state['phase']!='open':
            raise ReconciliationRequired('No confirmed pair inventory to close')
        plan=self.state['plan']
        snap,pos=await self.snapshot()
        if snap['openOrders'] or set(pos)-set(plan['plan']):
            self.save(phase='unknown',pending='foreign-inventory')
            raise ReconciliationRequired('Unexpected inventory or working order')
        for s,leg in pos.items():
            if leg['qty']*plan['plan'][s]['side']<=0:
                raise ReconciliationRequired('Position side mismatch')
            await self.action('place_market',s,leg['qty']<0,abs(leg['qty']),reduce_only=True,slippage_bps=30)
            after,remaining=await self.snapshot()
            if after['openOrders'] or s in remaining or set(remaining)-set(plan['plan']):
                raise ReconciliationRequired('Exit not flat; manual reconciliation needed')
            self.save(phase='open',pending=None)
        self.save(phase='idle',pending=None)
