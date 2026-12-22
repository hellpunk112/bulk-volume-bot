"""Cost-first paper experiment; no wallet, exchange orders or artificial fills."""
import math
import statistics
import time
import uuid

from .audit_paper import AuditPaper, book_price, signed_evidence
from .balanced import key
from .engine import now_ms


def half_life(a, b, beta):
    residual = [math.log(x)-beta*math.log(y) for x,y in zip(a,b)]
    x, y = residual[:-1], residual[1:]
    var = statistics.variance(x)
    phi = statistics.covariance(x,y)/var if var > 1e-14 else 1
    return -math.log(2)/math.log(phi) if 0 < phi < 1 else (1 if -1 < phi <= 0 else math.inf)


class CostFirstPaper(AuditPaper):
    cost_first_research = True

    def __init__(self):
        super().__init__()
        self.pending = None
        self.seen_prints = set()
        self.metrics = self.state.setdefault('costFirstMetrics', {})
        self.config['liveTradingEnabled'] = False

    def count(self, name):
        self.metrics[name] = self.metrics.get(name, 0)+1

    def estimate(self, row, definition, mode, orientation):
        bars = [(self.market(s).get('meta') or {}).get('auditFastBars') or {} for s in definition]
        ts = sorted(set(bars[0]) & set(bars[1]))[-720:]
        # Don't train across missing candles or a stale feed.
        if len(ts)<250 or now_ms()-ts[-1]>600000 or any(y-x!=300000 for x,y in zip(ts,ts[1:])):
            return super().estimate(row, definition, mode, orientation)
        a,b = [[m[t] for t in ts] for m in bars]
        if any(not math.isfinite(v) or v<=0 for v in a+b):
            return 'Invalid fast history'
        la,lb = list(map(math.log,a)),list(map(math.log,b))
        x,y=lb[-169:-1],la[-169:-1]
        var=statistics.variance(x)
        beta=statistics.covariance(x,y)/var if var>1e-14 else 0
        if not .15<=beta<=4 or abs(beta-row['beta'])/row['beta']>.35:
            return 'Fast hedge ratio disagrees'
        residual=[la[i]-beta*lb[i] for i in range(len(a))]
        history=residual[-73:-1]
        sd=statistics.stdev(history)
        if sd<=1e-12:
            return 'Flat fast signal'
        z=(residual[-1]-statistics.mean(history))/sd
        drift=(residual[-1]-residual[-9])/sd
        threshold=self.live_spread_z_entry()
        if not (orientation*z<=-threshold if mode=='mean-reversion'
                else orientation*drift>=.8 and abs(z)<threshold):
            return 'Fast signal not confirmed'
        hl = half_life(a[-168:],b[-168:],beta)
        # Separate historical selection and subsequent validation; neither sees future bars.
        # This is not a formal cointegration test.
        split = len(ts)*2//3
        choices = []
        ck = (tuple(definition),mode,orientation,tuple(ts),tuple(a),tuple(b),row['beta'])
        if ck in self.evidence_cache:
            return self.evidence_cache[ck]
        for h in (1,3,6,12):
            if mode=='mean-reversion' and hl>2*h:
                continue
            train = signed_evidence(a[:split],b[:split],mode,orientation,h,
                                    self.live_spread_z_entry(),ts[:split],300000)
            if len(train)<12:
                continue
            edge = statistics.mean(train)-statistics.stdev(train)/math.sqrt(len(train))
            if edge>0:
                choices.append((edge/h,h,edge))
        result = 'No positive fast-horizon evidence'
        if choices:
            _,h,train_edge = max(choices)
            val = signed_evidence(a[split:],b[split:],mode,orientation,h,
                                  self.live_spread_z_entry(),ts[split:],300000)
            if len(val)>=10:
                edge = min(train_edge,statistics.mean(val)-statistics.stdev(val)/math.sqrt(len(val)))
                if edge>0:
                    result = edge,len(val),5*h
        if len(self.evidence_cache)>=64:
            self.evidence_cache.clear()
        self.evidence_cache[ck]=result
        return result

    def fill_rate(self, symbol, maker):
        # Do not assume unverified rebates (configured fee can be positive).
        return max(0.,self.fee_rate(True)) if maker else super().fill_rate(symbol,False)

    def price_plan(self, row, plan, cost):
        # Price one passive entry, one taker hedge and two taker exits.
        # Keep full adverse funding charge and an extra hedge-risk allowance.
        options = []
        for symbol,leg in plan.items():
            bid,ask = self.best(symbol)
            px,queued = bid if leg['side']>0 else ask
            if bid[0]>=ask[0] or queued<=0:
                continue
            saving = leg['qty']*(leg['side']*(leg['price']-px)+
                      leg['price']*self.fill_rate(symbol,False)-px*self.fill_rate(symbol,True))
            penalty = leg['qty']*px*max(2.,float(self.config['slippageBps']))/10000
            options.append((saving-penalty,symbol,px,queued))
        row.pop('makerPlan',None)
        if options:
            saving,symbol,px,queued = max(options)
            if saving>0:
                row['makerPlan'] = dict(symbol=symbol,price=px,ahead=queued)
                cost -= saving
        return max(0.,cost)

    def net_floor(self, cost):
        return 0.

    def rank_key(self, r):
        # Cost constraint enforced in assess. Prioritize potential gross turnover
        # per hour; shorter holds and cheaper round trips break ties.
        return (r['target']*4/(r['horizonMinutes']+0.5),
                -r['cost']/(2*r['target']),r['auditScore'])

    def enter(self, row):
        if self.pending or self.assess(row):
            return
        maker = row.get('makerPlan')
        if not maker:
            return super().enter(row)
        self.pending = dict(row=row.copy(), **maker, created=now_ms())
        self.seen_prints.clear()
        self.count('quotes')
        self.log('info','Cost-first paper quote '+key(row))

    def check_maker_fill(self, symbol, trade):
        p = self.pending
        if not p or p['symbol']!=symbol:
            return
        if (not self.active() or self.state.get('flattenPending') or now_ms()-p['created']>30000
            or self.blocked_reason(symbol)):
            self.pending=None
            self.count('cancelled')
            return
        row = p['row']
        leg = row['plan'][symbol]
        side = leg['side']
        try:
            ts = int(trade['time'])
            px,qty = float(trade['px']),float(trade['sz'])
        except (ValueError,TypeError,KeyError):
            return
        if ts<10**11:
            ts*=1000
        if not p['created']<ts<=now_ms()+1000 or not math.isfinite(px) or not math.isfinite(qty) or qty<=0:
            return
        aggressor = str(trade.get('side') or '').lower()
        if aggressor not in (('sell','s') if side>0 else ('buy','b')):
            return
        # Only prints at our queue price; a through-print does not establish
        # the intervening queue's fill or its volume.
        if not math.isclose(px,p['price'],rel_tol=1e-10,abs_tol=1e-12):
            return
        fingerprint = (ts,px,qty,aggressor)
        if fingerprint in self.seen_prints:
            return
        self.seen_prints.add(fingerprint)
        if len(self.seen_prints)>5000:
            self.pending=None
            self.count('cancelled')
            return
        consumed = min(qty,p['ahead'])
        p['ahead']-=consumed
        fill_qty = min(leg['qty'],qty-consumed)
        if fill_qty<=1e-12:
            return
        self.pending=None  # Cancel unfilled remainder, do not chase.
        hedge = next(s for s in row['plan'] if s!=symbol)
        hleg = row['plan'][hedge]
        pid=uuid.uuid4().hex[:12]
        pair=dict(id=pid,long=row['long'],short=row['short'],time=now_ms(),target=row['target'],
                  fees=0,regime=row['regimeMode'],hedgeRatio=row['hedgeRatio'],
                  horizonMinutes=row['horizonMinutes'],edge=row['edge'],orphan=True)
        fill=self.apply_fill(symbol,side,fill_qty,p['price'],'balanced',True,pid)
        pair['fees']=fill['fee']
        self.state['pairs'].append(pair)
        self.count('makerFills')
        # Same initial dollar hedge ratio, reprice against a fresh book.
        amount=fill_qty*p['price']*(hleg['qty']*hleg['price'])/(leg['qty']*leg['price'])
        ref=self.mark(hedge) or 0
        meta=self.market(hedge).get('meta') or {}
        q=self.round_qty(amount/ref,meta.get('sizeIncrement')) if ref>0 else 0
        price=book_price(self.market(hedge).get('book') or {},hleg['side'],q,
                       float(self.config['slippageBps'])) if self.fresh(hedge) else None
        if price and q*price>amount:
            q=self.round_qty(amount/price,meta.get('sizeIncrement'))
            price=book_price(self.market(hedge).get('book') or {},hleg['side'],q,
                           float(self.config['slippageBps']))
        if (not price or q*price<float(meta.get('minNotional') or 0) or
            q*price>amount+1e-6 or q*price<amount*.95 or
            self.gross()+q*max(price,ref)>float(self.config['maxGrossUsd'])+1e-6 or
            self.symbol_exposure(hedge)+q*max(price,ref)>self.config['maxPerSymbolUsd'] or
            any(l['symbol']==hedge for l in self.state['lots'])):
            self.count('hedgeFailures')
            return  # exits() unwinds the actual orphan fill, even if losing.
        fill=self.apply_fill(hedge,hleg['side'],q,price,'balanced',False,pid)
        pair['fees']+=fill['fee']
        pair['target']=(fill_qty*p['price']+q*price)/2
        pair['edge']*=fill_qty/leg['qty']
        pair['orphan']=False
        self.count('hedges')

    def tick(self):
        if self.pending:
            p=self.pending
            if (now_ms()-p['created']>30000 or not self.active() or self.state.get('flattenPending') or
                any(not self.fresh(s) or self.blocked_reason(s) for s in p['row']['plan'])):
                self.pending=None
                self.count('cancelled')
        # Defer new entries while a quote or orphan exists; still evaluate risk and exits.
        if self.pending or any(p.get('orphan') for p in self.state['pairs']):
            self.next_check=time.time()+1
        super().tick()
        if self.state.get('halted') or self.state.get('flattenPending'):
            self.pending=None

    def exits(self, force=None):
        for pair in list(self.state['pairs']):
            if not pair.get('orphan'):
                continue
            lots=self.pair_lots(pair)
            if not all(self.fresh(l['symbol']) and self.taker_price(l['symbol'],-l['side']) for l in lots):
                continue
            net=-pair['fees']+sum(l['funding']+l['qty']*(l['side']*(
                self.taker_price(l['symbol'],-l['side'])-l['entry'])-
                self.taker_price(l['symbol'],-l['side'])*self.fill_rate(l['symbol'],False)) for l in lots)
            self.close_lots(lambda l:l['pairId']==pair['id'],'Unhedged fill rescue','balanced')
            if not self.pair_lots(pair):
                self.state['pairs'].remove(pair)
                self.state['closedPairs']=(self.state['closedPairs']+[dict(pair,net=net,reason='Unhedged fill rescue',closed=now_ms())])[-200:]
                self.state.setdefault('timeouts',{})[key(pair)]=time.time()+90
                self.record_roundtrip()
        super().exits(force)

    def profit_target(self, pair):
        # Harvest earlier if realistic net PnL has reached half the expected edge.
        return max(0.,min(pair['target']*.006,pair.get('edge',pair['target']*.012)*.5))

    def hold_limit(self, pair):
        # Earlier expiry only if net is nonnegative; retain baseline emergency
        # time cap rather than crystallizing routine losses for volume.
        if pair.get('net',-1)>=0:
            return min(60,pair.get('horizonMinutes',60))*60000
        return 3600000
