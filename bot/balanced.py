"""Paper-only spread execution using the BULK market scanner and paper ledger."""
import math
import time
import uuid

from .engine import PaperEngine, now_ms


def key(row):
    return '/'.join(sorted([row['long'], row['short']]))


class Balanced(PaperEngine):
    evidence_hours = 1

    def __init__(self):
        super().__init__()
        self.config.update(liveTradingEnabled=False, makerEnabled=False, dnEnabled=False,
                           paceEnabled=False, liveMmEnabled=True, liveSpreadMode='current',
                           scanIntervalSec=180, liveSpreadMaxPairs=2, maxGrossUsd=800,
                           maxPerSymbolUsd=200, liveSpreadMinLegUsd=50, liveSpreadMaxLegUsd=200,
                           liveSpreadMinCorrelation=0.65, liveSpreadMaxHoldHours=1)
        self.decisions = []
        self.next_check = 0
        self.status = 'Waiting for market data'

    def fill_rate(self, symbol, maker):
        return self.taker_fee_bps(symbol) / 10000

    def fresh(self, s):
        bid, ask = self.best(s)
        return bool(bid and ask and 0 < bid[0] <= ask[0] and
                    time.time() - self.market(s).get('bookAt', 0) < 15)

    def assess(self, row):
        symbols = row['long'], row['short']
        if not all(self.fresh(s) for s in symbols):
            return 'Stale or missing book'
        observations = row.get('expectedEvidenceSamples') or 0
        move = (row.get('expectedEvidenceZ') or 0) * (row.get('spreadSd') or 0)
        if observations < 10 or not math.isfinite(move) or move <= 0:
            return 'Insufficient positive evidence'
        account = {'positions': [dict(symbol=l['symbol'], size=l['qty'], mark=self.mark(l['symbol']))
                                 for l in self.state['lots']]}
        target, sizing = self.live_spread_dynamic_target(row, self.config['liveSpreadMaxLegUsd'],
                                                         account, self.config['liveSpreadMinLegUsd'])
        if not target:
            return sizing['reason']
        reason = self.live_spread_entry_liquidity_reason(row, target)
        if reason:
            return reason
        risk = self.live_spread_risk_metrics(dict(row, targetUsd=target))
        if any(risk.get(k) for k in ('volSpike', 'level2', 'level3')):
            return 'Unstable market'
        # Model four taker fills including the full round-trip quoted spread.
        cost = 0
        for s in symbols:
            bid, ask = self.best(s)
            if min(p * q for p, q in (bid, ask)) < target:
                return 'Insufficient top-of-book depth'
            cost += (ask[0] - bid[0]) / self.mark(s)
            cost += 2 * (self.taker_fee_bps(s) + self.config['slippageBps']) / 10000
        row.update(target=target, edge=target * (move - cost), cost=target * cost)
        if row['edge'] < max(0.02, target * cost * 0.25):
            return 'Edge below cost buffer'
        return None

    def select(self, rows):
        self.decisions = []
        cooldown = self.state.setdefault('timeouts', {})
        used = {l['symbol'] for l in self.state['lots']}
        seen = set()
        for row in rows:
            name = key(row)
            if name in seen or used.intersection([row['long'], row['short']]):
                continue
            seen.add(name)
            if cooldown.get(name, 0) > time.time():
                reason = 'Cooling down'
            else:
                reason = self.assess(row)
                if reason:
                    cooldown[name] = time.time() + 30
            self.decisions.append(dict(pair=name, reason=reason or 'Selected', edge=row.get('edge')))
            if not reason:
                return row

    def enter(self, row):
        pid = uuid.uuid4().hex[:12]
        pair = dict(id=pid, long=row['long'], short=row['short'], time=now_ms(),
                    target=row['target'], fees=0, regime=row.get('regimeMode'))
        for symbol, side in [(pair['long'], 1), (pair['short'], -1)]:
            px = self.taker_price(symbol, side)
            fill = self.apply_fill(symbol, side, row['target']/px, px, 'balanced', False, pid)
            pair['fees'] += fill['fee']
        self.state['pairs'].append(pair)
        self.log('trade', 'Opened ' + key(pair))

    def exits(self, force=None):
        for pair in list(self.state['pairs']):
            lots = self.pair_lots(pair)
            if len(lots) != 2 or not all(self.fresh(l['symbol']) for l in lots):
                self.status = 'Waiting for fresh exit prices'
                continue
            net = -pair['fees']
            for lot in lots:
                s = lot['symbol']
                px = self.taker_price(s, -lot['side'])
                net += lot['funding'] + lot['qty'] * (
                    lot['side'] * (px - lot['entry']) - px * self.fill_rate(s, False))
            pair['net'] = net
            reason = force
            if not reason:
                if net <= -pair['target'] * .005:
                    reason = 'Loss limit'
                elif net >= pair['target'] * .006:
                    reason = 'Take profit'
                elif now_ms() - pair['time'] >= 3600000:
                    reason = 'Time limit'
            if reason:
                self.close_lots(lambda l: l['pairId'] == pair['id'], reason, 'balanced')
                self.state['pairs'].remove(pair)
                self.state['closedPairs'] = (self.state['closedPairs'] +
                    [dict(pair, reason=reason, closed=now_ms())])[-200:]
                self.state.setdefault('timeouts', {})[key(pair)] = time.time() + 90
                self.record_roundtrip()
                self.log('trade', f'{key(pair)} · {reason} · ${net:.3f}')

    def tick(self):
        t = time.time()
        self.update_day()
        self.accrue_funding(min(10, max(0, t - (self.last_eval or t))))
        self.last_eval = t
        self.mark_dirty()
        self.config['closeOnRisk'] = False  # Close via paired exits, never a wallet.
        self.evaluate_risk()
        self.status = 'Monitoring'
        if self.state.get('halted') or self.state.get('flattenPending'):
            self.exits('Risk stop' if self.state['halted'] else 'Manual close')
            self.state['flattenPending'] = bool(self.state['pairs'])
            self.status = 'Waiting for exit prices' if self.state['pairs'] else 'Stopped'
            return
        self.exits()
        if not self.active():
            self.status = 'Entries paused'
        elif not self.scan_ready or not any(self.fresh(s) for s in self.selected) or t - self.last_scan > 600:
            self.status = 'Waiting for fresh data'
        elif len(self.state['pairs']) >= self.config['liveSpreadMaxPairs'] or self.roundtrip_rate_limited():
            self.status = 'Capacity limit'
        elif t >= self.next_check:
            self.next_check = t + 15
            rows = self.live_spread_choice(ranked=True) or []
            candidate = self.select(rows)
            if candidate:
                self.enter(candidate)
