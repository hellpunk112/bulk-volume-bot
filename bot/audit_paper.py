"""Opt-in, paper-only research variant; never sends exchange orders."""
import math
import statistics
import time

from .balanced import Balanced, key
from .bulk import levels
from .engine import now_ms


def signed_evidence(a, b, mode, orientation, horizon=1, threshold=1.2, timestamps=None, interval_ms=3600000):
    """Walk-forward conditional returns per gross dollar; no overlapping outcomes.

    Estimate beta from observations strictly preceding each signal and freeze it
    through that signal's outcome. Inputs must be aligned, closed hourly bars.
    """
    n = min(len(a), len(b), 720)
    if n < 80 or orientation not in (-1, 1):
        return []
    a, b = a[-n:], b[-n:]
    timestamps = timestamps[-n:] if timestamps is not None else None
    if any(not math.isfinite(x) or x <= 0 for x in a + b):
        return []
    la, lb = list(map(math.log, a)), list(map(math.log, b))
    out = []
    i = 72
    while i + horizon < n:
        x, y = lb[max(0, i-168):i], la[max(0, i-168):i]
        var = statistics.variance(x)
        beta = statistics.covariance(x, y)/var if var > 1e-14 else 0
        if not .15 <= beta <= 4:
            i += 1
            continue
        history = [la[j]-beta*lb[j] for j in range(i-72,i)]
        sd = statistics.stdev(history)
        if sd <= 1e-12:
            i += 1
            continue
        current = la[i]-beta*lb[i]
        z = (current-statistics.mean(history))/sd
        drift = (current-(la[i-8]-beta*lb[i-8]))/sd
        match = (orientation*z <= -threshold if mode == 'mean-reversion'
                 else orientation*drift >= .8 and abs(z) < threshold)
        if match and (timestamps is None or timestamps[i+horizon]-timestamps[i] == horizon*interval_ms):
            # Dollar PnL at fixed initial hedge weights, not volatility or log-price PnL.
            out.append(orientation*((a[i+horizon]/a[i]-1) -
                       beta*(b[i+horizon]/b[i]-1))/(1+beta))
            i += horizon
        else:
            i += 1
    return out


def book_price(book, side, qty, slip_bps):
    """Conservative depth VWAP with extra slippage; None if depth insufficient."""
    if qty <= 0 or not math.isfinite(qty):
        return None
    bids, asks = levels(book)
    remaining, cost = qty, 0.
    for price, size in (asks if side > 0 else bids):
        if price <= 0 or size <= 0:
            continue
        used = min(remaining, size)
        cost += used*price
        remaining -= used
        if remaining <= 1e-9:
            return cost/qty * (1 + side*slip_bps/10000)
    return None


class AuditPaper(Balanced):
    """Research only; baseline Balanced and V1 remain unchanged by default."""
    audit_candidate_scoring = True

    def __init__(self):
        super().__init__()
        self.evidence_hours = 1
        self.evidence_cache = {}
        self.rejection_counts = self.state.setdefault('auditRejections', {})

    def estimate(self, row, definition, mode, orientation):
        a, b = definition
        bars = [(self.market(s).get('meta') or {}).get('auditHourlyBars') or {} for s in definition]
        timestamps = sorted(bars[0])
        if (not timestamps or timestamps != sorted(bars[1]) or
                now_ms()-timestamps[-1] > 7200000):
            return 'Unaligned or stale hourly bars'
        closes = [[b[t] for t in timestamps] for b in bars]
        cache_key = (a,b,mode,orientation,tuple(timestamps),tuple(closes[0]),tuple(closes[1]))
        if cache_key not in self.evidence_cache:
            if len(self.evidence_cache) >= 64:
                self.evidence_cache.clear()
            self.evidence_cache[cache_key] = signed_evidence(*closes,mode,orientation,
                                                            threshold=self.live_spread_z_entry(),timestamps=timestamps)
        samples = self.evidence_cache[cache_key]
        if len(samples)<10:
            return 'Insufficient signed evidence'
        edge = statistics.mean(samples)-statistics.stdev(samples)/math.sqrt(len(samples))
        if not math.isfinite(edge) or edge <= 0:
            return 'Nonpositive conservative signed edge'
        return edge, len(samples), 60

    def price_plan(self, row, plan, cost):
        return cost

    def net_floor(self, cost):
        return max(.02, .25*cost)

    def assess(self, row):
        long, short = row['long'], row['short']
        symbols = (long, short)
        if long == short or any(l['symbol'] in symbols for l in self.state['lots']):
            return 'One-way symbol conflict'
        if not all(self.fresh(s) for s in symbols):
            return 'Stale or missing book'
        if any(self.blocked_reason(s) for s in symbols):
            return 'Market risk/news guard'
        definition = (row.get('pairDefinition') or '').split('/')
        if len(definition) != 2 or set(definition) != set(symbols):
            return 'Missing pair orientation'
        if not row.get('betaStable') or row.get('structuralBreak') or not row.get('longEnoughData'):
            return 'Unstable or insufficient relationship'
        beta = float(row.get('beta') or 0)
        rb = float(row.get('returnBeta') or 0)
        if not .15 <= beta <= 4 or not .15 <= rb <= 4 or abs(rb-beta)/beta > .35:
            return 'Price and return hedge ratios disagree'
        a,b = definition
        weights = {a:1/(1+beta), b:beta/(1+beta)}
        mode = row.get('regimeMode')
        if mode not in ('momentum','mean-reversion'):
            return 'Unknown regime'
        orientation = 1 if a == long else -1
        evidence = self.estimate(row, definition, mode, orientation)
        if isinstance(evidence, str):
            return evidence
        edge, samples, horizon = evidence
        # Preferred leg size is not a minimum executable size. Preserve total cap.
        account = {'positions':[dict(symbol=l['symbol'],size=l['qty'],mark=self.mark(l['symbol']))
                                 for l in self.state['lots']]}
        base = float(self.config['liveSpreadMaxLegUsd'])
        target, sizing = self.live_spread_dynamic_target(row, base, account, 0)
        if not target:
            return sizing['reason']
        gross = 2*target
        for s,w in weights.items():
            gross = min(gross, base/w, float(self.config['maxPerSymbolUsd'])/w)
            bid,ask = self.best(s)
            gross = min(gross, min(bid[0]*bid[1],ask[0]*ask[1])/w)
        if gross <= 0:
            return 'No executable gross'
        notionals = {s:gross*w for s,w in weights.items()}
        plan = {}
        total_cost = 0.
        for s in symbols:
            amount = notionals[s]
            meta = self.market(s).get('meta') or {}
            if amount < float(meta.get('minNotional') or 0):
                return 'Below exchange minimum'
            reason = self.live_spread_entry_liquidity_reason(dict(long=s,short=s), amount)
            if reason:
                return reason
            side = 1 if s==long else -1
            mark = self.mark(s)
            slip = float(self.config['slippageBps'])
            qty = amount/mark
            entry = book_price(self.market(s)['book'],side,qty,slip)
            if entry is None:
                return 'Insufficient entry depth'
            qty = self.round_qty(amount/max(entry,mark), meta.get('sizeIncrement'))
            if qty <= 0 or qty*entry < float(meta.get('minNotional') or 0):
                return 'Quantity below exchange minimum'
            # Reprice after quantity rounding; bound final gross below allocated amount.
            entry = book_price(self.market(s)['book'],side,qty,slip)
            exit_px = book_price(self.market(s)['book'],-side,qty,slip)
            if entry is None or exit_px is None or qty*entry > amount+1e-6:
                return 'Insufficient round-trip depth or exposure'
            fee = self.fill_rate(s,False)
            total_cost += qty*(side*(entry-exit_px)+fee*(entry+exit_px))
            # Charge adverse funding for the modeled hour, never credit uncertain income.
            total_cost += max(0., side*float((self.market(s).get('ticker') or {}).get('fundingRate') or 0))*amount
            plan[s] = dict(side=side,qty=qty,price=entry)
        risk = self.live_spread_risk_metrics(dict(row,targetUsd=max(notionals.values())))
        if any(risk.get(k) for k in ('volSpike','level2','level3')):
            return 'Unstable market'
        executable_gross = sum(x['qty']*x['price'] for x in plan.values())
        row["horizonMinutes"] = horizon
        total_cost = self.price_plan(row, plan, total_cost)
        net = executable_gross*edge-total_cost
        row.update(target=executable_gross/2, plan=plan, edge=net, cost=total_cost,
                   hedgeRatio=beta, samples=samples, signedReturn=edge,
                   auditScore=net/executable_gross)
        if net < self.net_floor(total_cost):
            return 'Edge below cost buffer'
        return None

    def select(self, rows):
        self.decisions = []
        candidates = []
        seen = set()
        cooldown = self.state.setdefault('timeouts', {})
        for row in rows:
            # Evaluate both regimes separately; do not hide cheaper passing candidates.
            name = key(row)
            identity = (row['long'],row['short'],row.get('regimeMode'))
            if identity in seen:
                continue
            seen.add(identity)
            reason = 'Cooling down' if cooldown.get(name,0)>time.time() else self.assess(row)
            self.decisions.append(dict(pair=name,reason=reason or 'Eligible',edge=row.get('edge')))
            if reason:
                category = reason if len(self.rejection_counts)<100 or reason in self.rejection_counts else 'Other rejects'
                self.rejection_counts[category] = self.rejection_counts.get(category,0)+1
            else:
                candidates.append(row)
        if candidates:
            # Ranking only among strictly positive after-cost candidates.
            selected = max(candidates,key=self.rank_key)
            self.decisions.append(dict(pair=key(selected),reason='Selected',edge=selected['edge']))
            return selected

    def rank_key(self, r):
        return r['auditScore'], r['edge']

    def enter(self, row):
        import uuid
        if self.assess(row):
            return
        pid = uuid.uuid4().hex[:12]
        pair = dict(id=pid,long=row['long'],short=row['short'],time=now_ms(),
                    target=row['target'],fees=0,regime=row.get('regimeMode'),hedgeRatio=row['hedgeRatio'],
                    horizonMinutes=row['horizonMinutes'],edge=row['edge'])
        for symbol, leg in row['plan'].items():
            fill = self.apply_fill(symbol,leg['side'],leg['qty'],leg['price'],'balanced',False,pid)
            pair['fees'] += fill['fee']
        self.state['pairs'].append(pair)
        self.log('trade','Audit paper opened '+key(pair))

    def taker_price(self, symbol, side):
        # Only used for existing lots by inherited paired exits; use actual quantity.
        lots = [l for l in self.state['lots'] if l['symbol']==symbol and l['side']==-side]
        if lots:
            return book_price(self.market(symbol).get('book') or {},side,
                              sum(l['qty'] for l in lots),float(self.config['slippageBps']))
        return super().taker_price(symbol,side)

    def profit_target(self, pair):
        return pair['target']*.006

    def hold_limit(self, pair):
        return 3600000

    def exits(self, force=None):
        for pair in list(self.state['pairs']):
            lots = self.pair_lots(pair)
            if len(lots)!=2 or not all(self.fresh(l['symbol']) and
                    self.taker_price(l['symbol'],-l['side']) for l in lots):
                self.status = 'Waiting for executable exit prices'
                continue
            net = -pair['fees']
            for lot in lots:
                px = self.taker_price(lot['symbol'],-lot['side'])
                net += lot['funding'] + lot['qty']*(lot['side']*(px-lot['entry'])-
                                                    px*self.fill_rate(lot['symbol'],False))
            pair['net'] = net
            reason = force
            if not reason:
                if net <= -pair['target']*.005:
                    reason = 'Loss limit'
                elif net >= self.profit_target(pair):
                    reason = 'Take profit'
                elif now_ms()-pair['time'] >= self.hold_limit(pair):
                    reason = 'Time limit'
            if reason:
                self.close_lots(lambda l:l['pairId']==pair['id'],reason,'balanced')
                self.state['pairs'].remove(pair)
                self.state['closedPairs'] = (self.state['closedPairs']+
                    [dict(pair,reason=reason,closed=now_ms())])[-200:]
                self.state.setdefault('timeouts',{})[key(pair)] = time.time()+90
                self.record_roundtrip()
                self.log('trade',f'Audit paper closed {key(pair)}: {reason}')
