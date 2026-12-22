import os
import tempfile
import unittest
import asyncio

os.environ['DATA_DIR'] = tempfile.mkdtemp()

from bot.engine import PaperEngine
from bot.bulk import apply_l2_delta
from bot.news import NewsGuard
import time


def book(symbol, bid=99.0, ask=101.0):
    return {'symbol': symbol, 'levels': [[{'px': bid, 'sz': 2.0, 'n': 1}], [{'px': ask, 'sz': 2.0, 'n': 1}]]}


class EngineTests(unittest.TestCase):
    def make(self):
        e = PaperEngine()
        e.config['autoSelect'] = False
        e.config['cheapMode'] = False
        e.config['paceEnabled'] = True
        e.selected = ['BTC-USD']
        e.update_ticker('BTC-USD', {'symbol': 'BTC-USD', 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': 0.00001, 'quoteVolume': 1000000})
        e.market('BTC-USD')['book'] = book('BTC-USD')
        return e


    def test_weekly_volume_window_uses_saturday_1845_npt(self):
        from datetime import datetime, timezone
        from bot.wallet import weekly_volume_window
        start, end = weekly_volume_window(datetime(2026, 12, 16, 17, 30, tzinfo=timezone.utc))
        self.assertEqual(start.strftime('%Y-%m-%d %H:%M %z'), '2026-12-12 18:45 +0545')
        self.assertEqual((end - start).days, 7)

    def test_weekly_fill_volume_summarizes_each_account_once(self):
        from bot.wallet import summarize_fill_volume
        rows = [
            {'timestamp': 1000000000000000000, 'amount': 2.0, 'price': 100.0, 'maker': 'acct', 'taker': 'other'},
            {'timestamp': 1000000001000000000, 'amount': 1.0, 'price': 50.0, 'maker': 'other', 'taker': 'acct'},
            {'timestamp': 999999999000000000, 'amount': 10.0, 'price': 100.0, 'maker': 'acct', 'taker': 'other'},
        ]
        out = summarize_fill_volume(rows, 'acct', 1000000000000000000, 1000000002000000000)
        self.assertEqual(out['volumeUsd'], 250.0)
        self.assertEqual(out['makerVolumeUsd'], 200.0)
        self.assertEqual(out['takerVolumeUsd'], 50.0)
        self.assertEqual(out['fills'], 2)

    def test_market_maker_requires_trade_through(self):
        e = self.make()
        e.refresh_quote('BTC-USD')
        q = dict(e.market('BTC-USD')['quote'])
        # A trade merely touching the bid does not fill in the conservative model.
        e.check_maker_fill('BTC-USD', {'px': q['bid'], 'sz': 10, 'side': False, 'time': 1})
        self.assertEqual(len(e.state['lots']), 0)
        e.check_maker_fill('BTC-USD', {'px': q['bid'] - 0.01, 'sz': 10, 'side': False, 'time': 2})
        self.assertEqual(len(e.state['lots']), 1)
        self.assertEqual(e.state['lots'][0]['strategy'], 'mm')
        self.assertGreater(e.state['volumeTotalUsd'], 0)

    def test_cheap_mode_still_closes_existing_pace_lot(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.config['paceEnabled'] = False
        row = e.apply_fill('BTC-USD', 1, 0.5, 100.0, 'pace', maker=False)
        e.state['pace']['lotId'] = row['lotId']
        e.state['lots'][0]['time'] = 1
        asyncio.run(e.evaluate_pace())
        self.assertEqual(e.state['lots'], [])

    def test_dn_cost_filter_blocks_weak_carry(self):
        e = self.make()
        e.selected = ['BTC-USD', 'ETH-USD']
        for s, fr in [('BTC-USD', 0.00001), ('ETH-USD', -0.00001)]:
            e.update_ticker(s, {'symbol': s, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': fr, 'quoteVolume': 1000000})
            e.market(s)['book'] = book(s)
        e.config['dnMinCarryAprPct'] = 5000
        e.evaluate_dn_entries()
        self.assertEqual(e.state['pairs'], [])

    def test_close_lots_realizes_pnl_and_volume(self):
        e = self.make()
        e.apply_fill('BTC-USD', 1, 1.0, 100.0, 'test', maker=False, reduce_same_strategy=False)
        e.update_ticker('BTC-USD', {'symbol': 'BTC-USD', 'markPrice': 101.0, 'lastPrice': 101.0, 'fundingRate': 0})
        e.market('BTC-USD')['book'] = book('BTC-USD', 100.8, 101.2)
        n = e.close_lots(lambda l: True, 'test', strategy='test', maker=False)
        self.assertEqual(n, 1)
        self.assertEqual(e.state['lots'], [])
        self.assertGreater(e.state['realizedNetUsd'], -1.0)
        self.assertGreaterEqual(e.state['volumeTotalUsd'], 200.0)

    def test_dn_strong_carry_opens_same_asset_class_pair(self):
        e = self.make()
        e.config['dnMinCarryAprPct'] = 20
        e.config['dnExpectedHoldHours'] = 72
        e.selected = []
        # Positive funding favours shorts; negative funding favours longs. Both are crypto here.
        for s, fr in [('ABC-USD', -0.0001), ('XYZ-USD', 0.0001)]:
            e.update_ticker(s, {'symbol': s, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': fr, 'quoteVolume': 1000000})
            e.market(s)['book'] = book(s)
        e.evaluate_dn_entries()
        self.assertEqual(len(e.state['pairs']), 1)
        self.assertEqual(e.state['pairs'][0]['assetClass'], 'crypto')
        self.assertEqual(len(e.state['lots']), 2)

    def test_paced_volume_opens_and_closes(self):
        e = self.make()
        e.config['paceCooldownSec'] = 0
        asyncio.run(e.evaluate_pace())
        self.assertEqual(len(e.state['lots']), 1)
        lot = e.state['lots'][0]
        lot['time'] = 1  # force hold time to expire
        asyncio.run(e.evaluate_pace())
        self.assertEqual(len(e.state['lots']), 0)
        self.assertGreaterEqual(e.state['volumeTotalUsd'], 98.0)

    def test_inventory_skews_quotes_toward_reduction(self):
        e = self.make()
        e.apply_fill('BTC-USD', 1, 0.8, 100.0, 'mm', maker=True)
        e.market('BTC-USD')['quote'] = None
        e.refresh_quote('BTC-USD')
        q = e.market('BTC-USD')['quote']
        self.assertLess(q['bidSize'], q['askSize'])
        self.assertLess(q['bid'], q['fair'])

    def test_same_side_mm_fills_merge_into_one_way_net_lot(self):
        e = self.make()
        e.apply_fill('BTC-USD', 1, 0.4, 100.0, 'mm', maker=True)
        e.apply_fill('BTC-USD', 1, 0.4, 110.0, 'mm', maker=True)
        self.assertEqual(len(e.state['lots']), 1)
        self.assertAlmostEqual(e.state['lots'][0]['qty'], 0.8)
        self.assertAlmostEqual(e.state['lots'][0]['entry'], 105.0)

    def test_opposite_mm_fill_reduces_without_flipping_inventory(self):
        e = self.make()
        e.apply_fill('BTC-USD', 1, 0.2, 100.0, 'mm', maker=True)
        e.market('BTC-USD')['quote'] = {'bid': 0, 'ask': 100.0, 'bidSize': 0, 'askSize': 1.0, 'ts': 0, 'fair': 100.0}
        e.check_maker_fill('BTC-USD', {'px': 101.0, 'sz': 10, 'side': True, 'time': 2})
        self.assertEqual(e.state['lots'], [])

    def test_exposure_cap_does_not_block_mm_reduction(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.config['maxPerSymbolUsd'] = 50
        e.apply_fill('BTC-USD', 1, 1.0, 100.0, 'mm', maker=True)
        e.market('BTC-USD')['quote'] = {'bid': 0, 'ask': 100.0, 'bidSize': 0, 'askSize': 1.0, 'ts': 0, 'fair': 100.0}
        e.check_maker_fill('BTC-USD', {'px': 101.0, 'sz': 10, 'side': True, 'time': 2})
        self.assertEqual(e.state['lots'], [])

    def test_atr_stop_closes_losing_mm_inventory(self):
        e = self.make()
        e.market('BTC-USD')['meta']['atrPct'] = 1.0
        e.apply_fill('BTC-USD', 1, 0.5, 100.0, 'mm', maker=True)
        e.market('BTC-USD')['book'] = book('BTC-USD', 94.0, 95.0)
        e.evaluate_atr_stops()
        self.assertEqual(e.state['lots'], [])

    def test_roundtrip_rate_limit_blocks_overtrading(self):
        e = self.make()
        e.config['paceCooldownSec'] = 0
        e.config['maxRoundTripsPerHour'] = 1
        e.state['roundTripTimes'] = [int(time.time() * 1000)]
        asyncio.run(e.evaluate_pace())
        self.assertEqual(e.state['lots'], [])


    def test_cheap_mode_blocks_adverse_mm_entries_but_allows_flat_quotes(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.refresh_quote('BTC-USD')
        q = e.market('BTC-USD')['quote']
        self.assertGreater(q['bidSize'], 0)
        self.assertGreater(q['askSize'], 0)
        e.direction_signal = lambda symbol: {'side': -1, 'score': -0.5, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.market('BTC-USD')['quote'] = None
        e.refresh_quote('BTC-USD')
        q = e.market('BTC-USD')['quote']
        self.assertEqual(q['bidSize'], 0)
        self.assertGreater(q['askSize'], 0)

    def test_cheap_mode_prioritizes_reduction_when_flat_inventory_exists(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.direction_signal = lambda symbol: {'side': 0, 'score': 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.apply_fill('BTC-USD', 1, 0.2, 100.0, 'mm', maker=True)
        e.market('BTC-USD')['quote'] = None
        e.refresh_quote('BTC-USD')
        q = e.market('BTC-USD')['quote']
        self.assertEqual(q['bidSize'], 0)
        self.assertGreater(q['askSize'], 0)

    def test_cheap_mode_does_not_join_tight_touch(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.market('BTC-USD')['book'] = book('BTC-USD', 99.98, 100.00)
        e.refresh_quote('BTC-USD')
        q = e.market('BTC-USD')['quote']
        self.assertLess(q['bid'], 99.98)
        self.assertGreater(q['ask'], 100.00)

    def test_cheap_mode_disables_taker_paper_pace(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.config['paceEnabled'] = True
        e.config['paceCooldownSec'] = 0
        asyncio.run(e.evaluate_pace())
        self.assertEqual(e.state['lots'], [])

    def test_dynamic_live_price_stays_passive_inside_wide_spread(self):
        e = self.make()
        e.market('BTC-USD')['meta'].update({'tickSize': 0.01, 'sizeIncrement': 0.00000001})
        px, qty = e.live_price_qty('BTC-USD', 1, 50.0)
        self.assertGreater(px, 99.0)
        self.assertLess(px, 101.0)
        self.assertGreater(qty, 0)

    def test_news_guard_blocks_high_impact_usd_window(self):
        g = NewsGuard()
        now = int(time.time() * 1000)
        g.events = [{'title': 'CPI', 'country': 'USD', 'impact': 'high', 'time': now + 60000}]
        self.assertEqual(g.blocked(20, 10, True)['title'], 'CPI')
        g.events[0]['country'] = 'JPY'
        self.assertIsNone(g.blocked(20, 10, True))

    def test_l2_delta_updates_book_and_removes_zero_size(self):
        base = book('BTC-USD', 99.0, 101.0)
        delta = {'symbol': 'BTC-USD', 'updateType': 'delta', 'levels': [[{'px': 99.5, 'sz': 1.0, 'n': 1}], [{'px': 101.0, 'sz': 0.0, 'n': 0}]]}
        out = apply_l2_delta(base, delta)
        self.assertEqual(out['levels'][0][0]['px'], 99.5)
        self.assertEqual(out['levels'][1], [])


    def test_markout_tracks_adverse_fill_movement(self):
        e = self.make()
        e.apply_fill('BTC-USD', 1, 0.5, 100.0, 'mm', maker=True)
        row = e.state['markoutPending'][0]
        row['t'] = int(time.time() * 1000) - 31000
        e.update_ticker('BTC-USD', {'symbol': 'BTC-USD', 'markPrice': 99.0, 'lastPrice': 99.0, 'fundingRate': 0})
        e.market('BTC-USD')['book'] = book('BTC-USD', 98.5, 99.5)
        e.update_markouts()
        st = e.state['strategyStats']['BTC-USD']['mm']
        self.assertEqual(st['m30Count'], 1)
        self.assertLess(st['m30BpsSum'], 0)

    def test_toxic_markout_creates_symbol_cooldown(self):
        e = self.make()
        st = e.strategy_stat('BTC-USD', 'mm')
        st.update({'m120BpsSum': -10 * 1000, 'm120NotionalUsd': 1000, 'm120Count': 6})
        reason = e.edge_block_reason('BTC-USD', 12)
        self.assertEqual(reason, 'toxic fill markouts')
        self.assertGreater(e.state['symbolCooldowns']['BTC-USD'], time.time())

    def test_inventory_age_escalates_passive_reduction(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.apply_fill('BTC-USD', 1, 0.2, 100.0, 'mm', maker=True)
        lot = e.state['lots'][0]
        lot['time'] = int(time.time() * 1000) - 21 * 60000
        e.direction_signal = lambda symbol: {'side': 0, 'score': 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.market('BTC-USD')['quote'] = None
        e.refresh_quote('BTC-USD')
        q = e.market('BTC-USD')['quote']
        self.assertGreaterEqual(q['inventoryAgeMin'], 20)
        self.assertLessEqual(q['ask'], 101.0)

    def test_crypto_only_selection_penalizes_rwa(self):
        e = self.make()
        e.config['autoSelectCryptoOnly'] = True
        crypto = e.selection_score('ABC-USD', 1000000)
        rwa = e.selection_score('NVDA-USD', 1000000)
        self.assertGreater(crypto, rwa)

    def test_live_mm_quote_uses_live_inventory_cap(self):
        e = self.make()
        e.config['cheapMode'] = True
        e.direction_signal = lambda symbol: {'side': 0, 'score': 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        q = e.live_mm_quote('BTC-USD', 25.0)
        self.assertIsNotNone(q)
        self.assertLess(q['bid'], q['ask'])
        self.assertGreaterEqual(q['askSize'], q['bidSize'])
        q2 = e.live_mm_quote('BTC-USD', 50.0)
        self.assertEqual(q2['bidSize'], 0)


    def make_live_spread_setup(self):
        import types
        class FakeTrader:
            def __init__(self):
                self.limits=[]; self.markets=[]; self.cancels=[]; self.stops=[]
            async def set_leverage(self, symbol, lev):
                pass
            async def place_limit(self, symbol, is_buy, qty, price, reduce_only=False, tif='ALO'):
                self.limits.append({'symbol':symbol,'buy':is_buy,'qty':qty,'price':price,'reduce_only':reduce_only,'tif':tif})
                return {'statuses':[{'resting':{'oid':'oid-'+str(len(self.limits))}}],'orderId':'tx'}
            async def place_market(self, symbol, is_buy, qty, reduce_only=False, slippage_bps=30):
                self.markets.append({'symbol':symbol,'buy':is_buy,'qty':qty,'reduce_only':reduce_only})
                return {'statuses':[{'filled':{'oid':'m-'+str(len(self.markets))}}],'orderId':'m'}
            async def cancel(self, symbol, order_id):
                self.cancels.append((symbol, order_id))
            async def place_stop(self, symbol, trigger_above, qty, trigger_price, limit_price=None, slippage_bps=None):
                self.stops.append({'symbol':symbol,'trigger_above':trigger_above,'qty':qty,'trigger_price':trigger_price})
                return {'statuses':[{'resting':{'oid':'stop-x'}}],'orderId':'stop-x'}
            async def order_status(self, symbol, order_id):
                return {'state':'missing'}
        e = self.make()
        e.selected = ['BTC-USD', 'ETH-USD']
        e.update_ticker('ETH-USD', {'symbol':'ETH-USD','markPrice':100.0,'lastPrice':100.0,'fundingRate':0,'quoteVolume':1000000})
        e.market('ETH-USD')['book'] = book('ETH-USD')
        e.config['liveTradingEnabled'] = True
        e.config['liveMmEnabled'] = True
        e.config['liveMmHardStopEnabled'] = False
        e.config['liveMmOrderUsd'] = 25.0
        e.config['liveMaxOrderUsd'] = 50.0
        e.config['liveSpreadMinScoreDiff'] = 0.5
        e.config['liveSpreadMaxEntrySpreadBps'] = 500.0
        e.wallet_store = types.SimpleNamespace(owner='owner')
        e.wallet_status = {'authorized': True}
        fake = FakeTrader()
        e.live_trader = fake
        return e, fake

    def test_live_spread_places_passive_first_leg_then_market_hedge(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': -1 if symbol == 'BTC-USD' else 1, 'score': -2.0 if symbol == 'BTC-USD' else 2.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.config['liveMaxOrderUsd'] = 30.0
        e.market('BTC-USD')['meta']['atrPct'] = 2.0
        e.market('ETH-USD')['meta']['atrPct'] = 1.0
        account = {'positions': [], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(len(fake.limits), 1)
        entry = fake.limits[0]
        self.assertEqual(entry['symbol'], 'BTC-USD')
        self.assertFalse(entry['buy'])
        self.assertFalse(entry['reduce_only'])
        self.assertEqual(entry['tif'], 'ALO')
        self.assertEqual(e.live_spread_state()['phase'], 'entry')

        account['positions'] = [{'symbol':'BTC-USD','size':-entry['qty'],'entry':entry['price'],'mark':100.0}]
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(len(fake.markets), 1)
        hedge = fake.markets[0]
        self.assertEqual(hedge['symbol'], 'ETH-USD')
        self.assertTrue(hedge['buy'])
        self.assertFalse(hedge['reduce_only'])
        self.assertLessEqual(hedge['qty'] * 100.0, 30.01)
        self.assertAlmostEqual(hedge['qty'] * 100.0, abs(account['positions'][0]['size'] * account['positions'][0]['entry']), places=6)
        self.assertEqual(e.live_spread_state()['phase'], 'hedging')

    def test_live_spread_does_not_force_close_only_because_volatility_is_high(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.blocked_reason = lambda symbol: 'high short-term volatility'
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-5*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'open')
        self.assertEqual(fake.limits, [])
        self.assertEqual(fake.markets, [])

    def test_live_fill_reconciliation_uses_actual_exchange_price_and_fee(self):
        import types
        class FillTrader:
            account = 'acct'
            def __init__(self):
                self.rows = [{
                    'timestamp': int(time.time_ns()), 'sequence': 1, 'symbol': 'BTC-USD',
                    'amount': 0.1, 'price': 101.5, 'isBuy': True, 'maker': 'other', 'taker': 'acct',
                    'orderIdMaker': 'om', 'orderIdTaker': 'ot', 'fee': -0.035,
                }]
            async def account_fills(self):
                return self.rows
        e = self.make()
        e.config['liveTradingEnabled'] = True
        e.wallet_store = types.SimpleNamespace(owner='owner')
        e.wallet_status = {'authorized': True}
        e.live_trader = FillTrader()
        lv = e.live_state()
        lv['fillSyncStartNs'] = int(e.live_trader.rows[0]['timestamp']) - 1
        asyncio.run(e.reconcile_live_fills(force=True))
        self.assertAlmostEqual(lv['liveVolumeUsd'], 10.15)
        self.assertAlmostEqual(lv['liveTakerVolumeUsd'], 10.15)
        self.assertAlmostEqual(lv['liveFeesUsd'], 0.035)
        self.assertAlmostEqual(e.state['fills'][-1]['price'], 101.5)
        self.assertTrue(e.state['fills'][-1]['actual'])
        asyncio.run(e.reconcile_live_fills(force=True))
        self.assertAlmostEqual(lv['liveVolumeUsd'], 10.15)

    def test_live_economics_use_all_time_exchange_position_rows(self):
        import types
        from datetime import datetime, timezone
        day_ns = int(datetime.now(timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1e9)
        class PosTrader:
            account = 'acct'
            async def account_positions_history(self):
                return [
                    {'symbol':'BTC-USD','quantity':1.0,'openTime':day_ns+1,'closeTime':day_ns+2,'realizedPnl':2.0,'fees':-0.5,'funding':0.1},
                    {'symbol':'ETH-USD','quantity':-1.0,'openTime':day_ns-1000,'closeTime':day_ns-1,'realizedPnl':9.0,'fees':0,'funding':0},
                ]
        e = self.make()
        e.config['liveTradingEnabled'] = True
        e.wallet_store = types.SimpleNamespace(owner='owner')
        e.wallet_status = {'authorized': True}
        e.live_trader = PosTrader()
        async def acct(force=False):
            return {'positions':[{'symbol':'BTC-USD','size':1,'unrealizedPnl':0.25,'fees':-0.05,'funding':0.0}], 'openOrders': []}
        e.live_account = acct
        e.live_state()['liveTrackingStartNs'] = day_ns - 2000
        asyncio.run(e.reconcile_live_economics(force=True))
        lv=e.live_state()
        self.assertAlmostEqual(lv['liveEconomicClosedUsd'],10.6)
        self.assertAlmostEqual(lv['liveEconomicOpenUsd'],0.2)
        self.assertAlmostEqual(lv['liveEconomicNetUsd'],10.8)
        self.assertAlmostEqual(lv['liveEconomicCostUsd'],-10.8)
        self.assertEqual(len(lv['closedPositions']), 2)
        self.assertEqual(lv['closedPositions'][-1]['symbol'], 'BTC-USD')
        self.assertAlmostEqual(lv['closedPositions'][-1]['netUsd'], 1.6)


    def test_flat_fill_cash_prevents_duplicate_synthetic_profit(self):
        from unittest.mock import AsyncMock
        e, trader = self.make_live_spread_setup()
        trader.account = 'acct'
        t = time.time_ns()
        e.live_state()['liveTrackingStartNs'] = t - 10
        trader.account_fills = AsyncMock(return_value=[
            {'timestamp': t, 'symbol': 'SOL-USD', 'maker': 'acct', 'isBuy': True, 'amount': 1, 'price': 100},
            {'timestamp': t + 1, 'symbol': 'SOL-USD', 'taker': 'acct', 'amount': 1, 'price': 101, 'fee': -0.04},
        ])
        trader.account_positions_history = AsyncMock(return_value=[
            {'symbol': 'SOL-USD', 'closeTime': t + 2, 'realizedPnl': 1, 'fees': -0.04, 'funding': -0.01},
        ])
        e.live_account = AsyncMock(return_value={'positions': []})
        e.live_spread_state()['closedPairs'] = [
            {'long': 'SOL-USD', 'short': 'ETH-USD', 'pairId': 'scratch', 'closeTime': t // 1000000,
             'netUsd': 0.5, 'holdMin': 1.0},
        ]
        e.spread_pair_fill_fallback_rows = lambda rows, pairs: [
            {'netUsd': 0.53},
            {'symbol': 'ETH-USD', 'side': 'short', 'netUsd': 0.0, 'feesUsd': 0, 'closeTimeNs': t},
        ]
        asyncio.run(e.reconcile_live_fills(force=True))
        asyncio.run(e.reconcile_live_economics(force=True))
        self.assertAlmostEqual(e.live_state()['liveEconomicCostUsd'], -0.95)
        self.assertAlmostEqual(e.live_spread_state()['closedPairs'][0]['actualNetUsd'], 0.95)

    def test_closed_position_groups_pair_legs_and_sum_actual_net(self):
        e = self.make()
        rows = [
            {'symbol':'ZEC-USD','side':'long','qty':1,'netUsd':-2.5,'holdMin':70,'closeTime':100000,'closeTimeNs':100000000000,'openTimeNs':90000000000,'reason':'normal'},
            {'symbol':'NEAR-USD','side':'short','qty':2,'netUsd':3.8,'holdMin':70,'closeTime':100001,'closeTimeNs':100001000000,'openTimeNs':90001000000,'reason':'normal'},
        ]
        spread = [{'pairId':'p1','long':'ZEC-USD','short':'NEAR-USD','closeTime':100002,'holdMin':70.1,'reason':'take-profit'}]
        groups = e.build_closed_position_groups(rows, spread)
        self.assertEqual(len(groups), 1)
        self.assertTrue(groups[0]['pair'])
        self.assertAlmostEqual(groups[0]['netUsd'], 1.3)
        self.assertEqual([x['symbol'] for x in groups[0]['legs']], ['ZEC-USD', 'NEAR-USD'])
        self.assertEqual(groups[0]['reason'], 'take-profit')
        self.assertEqual(groups[0]['pairId'], 'p1')


    def test_spread_stats_replace_net_handles_sign_flip(self):
        stats = {'count': 2, 'wins': 0, 'losses': 2, 'winUsd': 0.0, 'lossUsd': -1.5, 'holdMin': 30.0}
        PaperEngine.live_spread_stats_replace_net(stats, -0.5, 1.25)
        self.assertEqual(stats['count'], 2)
        self.assertEqual(stats['wins'], 1)
        self.assertEqual(stats['losses'], 1)
        self.assertAlmostEqual(stats['winUsd'], 1.25)
        self.assertAlmostEqual(stats['lossUsd'], -1.0)

    def test_live_spread_closes_when_configured_take_profit_is_hit(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':99.9,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.1,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadTakeProfitUsd'] = 0.01
        e.config['liveSpreadExitBufferUsd'] = 0.01
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-5*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'closing')
        self.assertEqual(len(fake.limits), 2)
        self.assertTrue(all(x['reduce_only'] for x in fake.limits))
        self.assertIn('take-profit net', e.live_spread_state()['pairs'][0].get('closeReason', ''))



    def test_live_spread_small_positive_waits_for_take_profit(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':99.9,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.1,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadTakeProfitUsd'] = 2.0
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-5*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'open')
        self.assertEqual(fake.limits, [])

    def test_live_spread_volatility_can_close_small_positive(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':99.9,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.1,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadTakeProfitUsd'] = 2.0
        e.config['liveSpreadExitBufferUsd'] = 0.01
        e.config['maxVolatilityBps'] = 20.0
        now = _time.time()
        e.market('ETH-USD')['prices'] = [(now-100,100.0),(now-50,100.25),(now,100.0)]
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-5*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'closing')
        self.assertIn('volatility positive net', e.live_spread_state()['pairs'][0].get('closeReason', ''))


    def test_manual_spread_pair_close_request_closes_both_legs(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-5*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        ok, msg = e.request_live_spread_close('legacy')
        self.assertTrue(ok, msg)
        asyncio.run(e.evaluate_live_mm())
        pair = e.live_spread_state()['pairs'][0]
        self.assertEqual(pair.get('phase'), 'closing')
        self.assertEqual(pair.get('closeReason'), 'manual pair close')
        self.assertEqual(len(fake.limits), 2)
        self.assertTrue(all(x['reduce_only'] for x in fake.limits))

    def test_live_spread_time_stop_does_not_close_negative_pair(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.2,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':99.8,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadMaxHoldHours'] = 4.0
        e.config['liveSpreadTimeStopLossToleranceUsd'] = 0.25
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-4.5*3600)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'open')
        self.assertEqual(fake.limits, [])
        self.assertEqual(fake.markets, [])

    def test_live_spread_level2_divergence_reduces_half_once(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.market('ETH-USD')['meta']['priceAction'] = {'ret15mPct': 0.0}
        e.market('BTC-USD')['meta']['priceAction'] = {'ret15mPct': 0.5}
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-600)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(len(fake.markets), 2)
        self.assertTrue(all(x['reduce_only'] for x in fake.markets))
        self.assertAlmostEqual(sum(x['qty'] for x in fake.markets), 0.25)
        self.assertGreater(float(e.live_spread_state().get('volCooldownUntil') or 0), _time.time())

    def test_live_spread_close_records_win_loss_hold_stats(self):
        e, fake = self.make_live_spread_setup()
        st = e.live_spread_state()
        pair = {'pairId':'stats1','phase':'closing','long':'ETH-USD','short':'BTC-USD','openedAt':1000000,'lastNetUsd':0.42,'closeReason':'positive net','closeVolumeRecorded':{}}
        st['pairs'] = [pair]
        legs = {'long': {'symbol':'ETH-USD','qty':0.0}, 'short': {'symbol':'BTC-USD','qty':0.0}}
        asyncio.run(e.live_spread_finish_if_flat(st, pair, legs))
        rows = e.live_spread_state().get('closedPairs')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['netUsd'], 0.42)
        self.assertGreater(rows[0]['holdMin'], 0)
        stats = e.live_spread_state().get('stats')
        self.assertEqual(stats['count'], 1)
        self.assertEqual(stats['wins'], 1)
        self.assertAlmostEqual(stats['winUsd'], 0.42)

    def test_live_spread_profit_close_aborts_if_edge_fades_before_any_fill(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        pair = {'pairId':'fade1','phase':'closing','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-600)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{},'closeReason':'take-profit net $0.20 after costs','closeStartedAt':int(_time.time()*1000),'closeOrderIds':{'long':'c1','short':'c2'},'closeQty':{'long':0.25,'short':0.25},'closeVolumeRecorded':{}}
        st['pairs'] = [pair]
        st['phase'] = 'closing'
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(pair.get('phase'), 'open')
        self.assertEqual(len(fake.cancels), 2)
        self.assertEqual(fake.markets, [])

    def test_live_spread_expired_profit_close_reopens_without_market_fallback(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':99.9,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.1,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        pair = {'pairId':'expire1','phase':'closing','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-600)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{},'closeReason':'take-profit net $0.20 after costs','closeStartedAt':int((_time.time()-120)*1000),'closeOrderIds':{'long':'c1','short':'c2'},'closeQty':{'long':0.25,'short':0.25},'closeVolumeRecorded':{}}
        st['pairs'] = [pair]
        st['phase'] = 'closing'
        e.config['liveSpreadExitBufferUsd'] = 0.01
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(pair.get('phase'), 'open')
        self.assertEqual(len(fake.cancels), 2)
        self.assertEqual(fake.markets, [])

    def test_live_spread_cancels_stale_protective_stop_for_flat_symbol(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.0,'mark':100.0},
        ], 'openOrders': [{'orderId':'stale-stop','symbol':'SOL-USD','orderType':'stop','reduceOnly':True,'size':1.0,'trigger':{'px':90.0}}]}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-600)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertIn(('SOL-USD','stale-stop'), fake.cancels)

    def test_live_spread_emergency_waits_for_wick_confirmation_then_ladders(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.5,'entry':105.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.5,'entry':95.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadMaxLossUsd'] = 2.0
        e.config['liveSpreadWickConfirmSec'] = 8.0
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-600)*1000),'targetUsd':50.0,'estCostsUsd':0.0,'rescueTs':{},'correlation':0.8})
        asyncio.run(e.evaluate_live_mm())
        pair = e.live_spread_state()['pairs'][0]
        self.assertEqual(pair.get('phase'), 'open')
        self.assertTrue(pair.get('emergencySince'))
        self.assertEqual(fake.limits, [])
        pair['emergencySince'] = int((_time.time()-10)*1000)
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(pair.get('phase'), 'closing')
        self.assertEqual(len(fake.limits), 2)
        self.assertTrue(all(x['tif'] == 'GTC' and x['reduce_only'] for x in fake.limits))
        self.assertEqual(fake.markets, [])

    def test_live_spread_rescue_ladder_escalates_before_final_market(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        st = e.live_spread_state()
        pair = {'rescueLadder': {}}
        asyncio.run(e.live_spread_rescue_close('BTC-USD', 0.25, 'test emergency', st, pair))
        self.assertEqual(len(fake.limits), 1)
        self.assertEqual(fake.markets, [])
        row = pair['rescueLadder']['BTC-USD:1']
        row['startedAt'] = int((_time.time()-6)*1000)
        asyncio.run(e.live_spread_rescue_close('BTC-USD', 0.25, 'test emergency', st, pair))
        self.assertEqual(len(fake.limits), 2)
        self.assertEqual(fake.markets, [])
        row = pair['rescueLadder']['BTC-USD:1']
        row['startedAt'] = int((_time.time()-6)*1000)
        asyncio.run(e.live_spread_rescue_close('BTC-USD', 0.25, 'test emergency', st, pair))
        self.assertEqual(len(fake.markets), 1)

    def test_live_spread_dynamic_loss_and_liquidity_filter(self):
        e, fake = self.make_live_spread_setup()
        pair = {'correlation': 0.85, 'targetUsd': 25.0}
        self.assertGreater(e.live_spread_dynamic_max_loss(pair, {'volSpike': True}, 5.0), 5.0)
        self.assertLess(e.live_spread_dynamic_max_loss(pair, {'thinBooks': True}, 5.0), 5.0)
        choice = {'long': 'ETH-USD', 'short': 'BTC-USD'}
        self.assertIsNone(e.live_spread_entry_liquidity_reason(choice, 25.0))
        e.config['liveSpreadMaxEntrySpreadBps'] = 10.0
        self.assertIn('spread', e.live_spread_entry_liquidity_reason(choice, 25.0))

    def test_live_effective_leverage_reduces_during_volatility(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        e.config['liveLeverage'] = 20.0
        e.config['maxVolatilityBps'] = 40.0
        now = _time.time()
        self.assertEqual(e.live_effective_leverage('BTC-USD'), 20.0)
        e.market('BTC-USD')['prices'] = [(now-100,100.0),(now-50,100.3),(now,100.0)]
        self.assertLessEqual(e.live_effective_leverage('BTC-USD'), 8.0)

    def test_live_spread_missing_hedge_leg_starts_capped_ladder_close(self):
        e, fake = self.make_live_spread_setup()
        account = {'positions': [{'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0}], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':1,'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'closing')
        self.assertEqual(len(fake.markets), 0)
        self.assertEqual(len(fake.limits), 1)
        self.assertEqual(fake.limits[0]['symbol'], 'ETH-USD')
        self.assertFalse(fake.limits[0]['buy'])
        self.assertTrue(fake.limits[0]['reduce_only'])
        self.assertEqual(fake.limits[0]['tif'], 'GTC')


    def test_non_crypto_venue_symbols_are_excluded(self):
        from bot.engine import asset_class
        for sym in ('SOXL-USD','SPACEX-USD','PAXG-USD','ANT-USD'):
            self.assertNotEqual(asset_class(sym), 'crypto')
        for sym in ('BTC-USD','ETH-USD','SOL-USD','MON-USD','HYPE-USD'):
            self.assertEqual(asset_class(sym), 'crypto')

    def test_live_spread_can_open_multiple_pairs_on_distinct_symbols(self):
        e, fake = self.make_live_spread_setup()
        for sym in ('SOL-USD','HYPE-USD'):
            e.update_ticker(sym, {'symbol':sym,'markPrice':100.0,'lastPrice':100.0,'fundingRate':0,'quoteVolume':1000000})
            e.market(sym)['book'] = book(sym)
        e.selected = ['BTC-USD','ETH-USD','SOL-USD','HYPE-USD']
        e.config['liveSpreadMaxPairs'] = 2
        e.config['liveSpreadMaxTradFiPairs'] = 0
        scores = {'BTC-USD':-2.0,'SOL-USD':-1.0,'HYPE-USD':0.5,'ETH-USD':1.0}
        e.direction_signal = lambda symbol: {'side': 1 if scores[symbol] > 0 else -1, 'score': scores[symbol], 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        account = {'positions': [], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        asyncio.run(e.evaluate_live_mm())
        asyncio.run(e.evaluate_live_mm())
        pairs = e.live_spread_state()['pairs']
        self.assertEqual(len(pairs), 2)
        used = []
        for p in pairs:
            used.extend([p['long'], p['short']])
        self.assertEqual(len(used), len(set(used)))
        self.assertEqual(len(fake.limits), 2)
        self.assertTrue(all(x['tif'] == 'ALO' for x in fake.limits))

    def test_live_hard_stop_places_replaces_and_cleans_protective_order(self):
        class FakeTrader:
            def __init__(self):
                self.stops=[]; self.cancels=[]
            async def place_stop(self, symbol, trigger_above, qty, trigger_price, limit_price=None, slippage_bps=None):
                self.stops.append({'trigger_above':trigger_above,'qty':qty,'trigger_price':trigger_price,'slippage_bps':slippage_bps})
                return {'orderId':'stop-new','statuses':[{'resting':{'oid':'stop-new'}}]}
            async def cancel(self, symbol, order_id):
                self.cancels.append(order_id)
            async def order_status(self, symbol, order_id):
                return {'state':'missing'}
            async def place_market(self, symbol, is_buy, qty, reduce_only=False, slippage_bps=30):
                raise AssertionError('valid hard stop should not market-close')
        e = self.make()
        e.market('BTC-USD')['meta']['atrPct'] = 1.0
        e.market('BTC-USD')['meta']['tickSize'] = 0.01
        e.live_trader = FakeTrader()
        pos = {'symbol':'BTC-USD','size':0.2,'entry':100.0,'mark':99.0}
        row = {}
        asyncio.run(e.reconcile_live_mm_protection('BTC-USD', pos, 99.0, [], row))
        self.assertEqual(len(e.live_trader.stops), 1)
        self.assertFalse(e.live_trader.stops[0]['trigger_above'])
        self.assertAlmostEqual(e.live_trader.stops[0]['trigger_price'], 96.0, places=6)
        self.assertAlmostEqual(e.live_trader.stops[0]['qty'], 0.2)

        # A matching resting trigger is kept rather than duplicated.
        matching = [{'orderId':'stop-old','symbol':'BTC-USD','orderType':'stop','reduceOnly':True,'size':-0.2,'trigger':{'px':96.0}}]
        before = len(e.live_trader.stops)
        asyncio.run(e.reconcile_live_mm_protection('BTC-USD', pos, 99.0, matching, row))
        self.assertEqual(len(e.live_trader.stops), before)
        self.assertEqual(e.live_trader.cancels, [])

        # BULK may nest protection under the position instead of openOrders.
        pos_nested = dict(pos)
        pos_nested['protection'] = {'orders': [{'orderId':'stop-nested','orderType':'stop','trigger':{'px':96.0,'isAbove':False}}]}
        asyncio.run(e.reconcile_live_mm_protection('BTC-USD', pos_nested, 99.0, [], row))
        self.assertEqual(len(e.live_trader.stops), before)

        # A stale trigger is replaced, and a flat position cleans protection up.
        stale = [{'orderId':'stop-stale','symbol':'BTC-USD','orderType':'stop','reduceOnly':True,'size':-0.2,'trigger':{'px':97.0}}]
        asyncio.run(e.reconcile_live_mm_protection('BTC-USD', pos, 99.0, stale, row))
        self.assertIn('stop-stale', e.live_trader.cancels)
        self.assertEqual(len(e.live_trader.stops), before + 1)
        asyncio.run(e.reconcile_live_mm_protection('BTC-USD', {'symbol':'BTC-USD','size':0}, 99.0, matching, row))
        self.assertIn('stop-old', e.live_trader.cancels)

    def test_live_soft_force_reduce_quotes_inside_spread_passively(self):
        e = self.make()
        e.market('BTC-USD')['meta']['tickSize'] = 0.01
        q = e.live_mm_quote('BTC-USD', 25.0, force_reduce=True, reduce_frac=0.12)
        self.assertEqual(q['bidSize'], 0)
        self.assertGreater(q['askSize'], 0)
        self.assertLess(q['ask'], 101.0)
        self.assertGreater(q['ask'], 99.0)
        self.assertTrue(q['reducingOnly'])


    def test_dn_pair_close_retries_when_books_unavailable(self):
        e = self.make()
        for s in ['ABC-USD','XYZ-USD']:
            e.update_ticker(s, {'symbol': s, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': 0, 'quoteVolume': 1000000})
            e.market(s)['book'] = book(s)
        pair={'id':'p1','long':'ABC-USD','short':'XYZ-USD','assetClass':'crypto','notionalUsd':50.0,'openTime':int(time.time()*1000),'entryLong':100.0,'entryShort':100.0,'openCarryApr':0}
        e.state['pairs'].append(pair)
        e.apply_fill('ABC-USD',1,0.5,100.0,'dn',maker=False,pair_id='p1')
        e.apply_fill('XYZ-USD',-1,0.5,100.0,'dn',maker=False,pair_id='p1')
        e.market('ABC-USD')['book']=None;e.market('XYZ-USD')['book']=None
        e.market('ABC-USD')['ticker']=None;e.market('XYZ-USD')['ticker']=None
        e.evaluate_dn_exits()
        self.assertEqual(len(e.state['pairs']),1)
        self.assertEqual(len(e.state['lots']),2)
        for s in ['ABC-USD','XYZ-USD']:
            e.update_ticker(s, {'symbol': s, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': 0, 'quoteVolume': 1000000})
        e.market('ABC-USD')['book']=book('ABC-USD');e.market('XYZ-USD')['book']=book('XYZ-USD')
        e.evaluate_dn_exits()
        self.assertEqual(len(e.state['pairs']),0)
        self.assertEqual(len(e.state['lots']),0)

    def test_recovers_orphaned_dn_pair_tracking(self):
        e = self.make()
        for s in ['ABC-USD','XYZ-USD']:
            e.update_ticker(s, {'symbol': s, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': 0, 'quoteVolume': 1000000})
            e.market(s)['book'] = book(s)
        e.apply_fill('ABC-USD',1,0.5,100.0,'dn',maker=False,pair_id='orphan1')
        e.apply_fill('XYZ-USD',-1,0.5,100.0,'dn',maker=False,pair_id='orphan1')
        e.repair_dn_pair_tracking()
        self.assertEqual(len(e.state['pairs']),1)
        self.assertEqual(e.state['pairs'][0]['id'],'orphan1')

    def test_live_volume_is_tracked_separately_from_paper_volume(self):
        from unittest.mock import AsyncMock
        e, trader = self.make_live_spread_setup()
        trader.account = 'acct'
        e.live_state()['fillSyncStartNs'] = time.time_ns()
        trader.account_fills = AsyncMock(return_value=[{
            'timestamp': time.time_ns(), 'maker': 'acct', 'symbol': 'BTC-USD',
            'amount': 1.25, 'price': 100.0, 'isBuy': True,
        }])
        before = float(e.state.get('volumeTotalUsd') or 0)
        asyncio.run(e.reconcile_live_fills(force=True))
        lv = e.live_state()
        self.assertEqual(float(e.state.get('volumeTotalUsd') or 0), before)
        self.assertEqual(lv['liveVolumeUsd'], 125.0)
        self.assertEqual(lv['liveDayVolumeUsd'], 125.0)
        self.assertEqual(lv['liveMakerVolumeUsd'], 125.0)
        self.assertEqual(lv['liveTakerVolumeUsd'], 0.0)
        self.assertEqual(e.state['fills'][-1]['strategy'], 'live-mm')
        self.assertTrue(e.state['fills'][-1]['live'])

    def test_fill_history_follows_pages_and_rejects_cursor_loops(self):
        from unittest.mock import MagicMock, patch
        from bot.wallet import account_fill_history

        def page(rows, cursor):
            response = MagicMock()
            response.__aenter__.return_value.raise_for_status = MagicMock()
            response.__aenter__.return_value.json.return_value = {
                'data': rows, 'page': {'hasMore': bool(cursor), 'nextCursor': cursor},
            }
            return response

        with patch('bot.wallet.aiohttp.ClientSession') as client:
            post = MagicMock()
            client.return_value.__aenter__.return_value.post = post
            post.side_effect = [page([1], 'next'), page([2], None)]
            self.assertEqual(asyncio.run(account_fill_history('acct')), [1, 2])
            self.assertEqual(post.call_args.kwargs['json']['cursor'], 'next')
            post.side_effect = [page([1], 'next'), page([2], 'next')]
            with self.assertRaisesRegex(ValueError, 'Incomplete'):
                asyncio.run(account_fill_history('acct'))

    def test_halted_fill_replay_repairs_legacy_totals_and_survives_restart(self):
        import json
        from datetime import datetime, timezone
        from unittest.mock import AsyncMock
        midnight = int(datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()) * 10**9
        rows = [{'timestamp': midnight - 1, 'sequence': i, 'symbol': 'BTC-USD',
                 'maker': 'acct', 'price': 100, 'amount': 1} for i in range(601)]
        rows.append({'timestamp': midnight, 'sequence': 601, 'symbol': 'ETH-USD',
                     'taker': 'acct', 'price': 50, 'amount': 2, 'fee': -0.03})
        e, trader = self.make_live_spread_setup()
        trader.account = 'acct'
        trader.account_fills = AsyncMock(return_value=rows + [rows[0], dict(rows[-1], taker='other')])
        e.state['halted'] = True
        e.live_state().update({'processedFillKeys': list(range(600)), 'liveVolumeUsd': 999999,
                               'liveTrackingStartNs': midnight - 2, 'fillSyncStartNs': midnight})
        complete = trader.account_fills.return_value
        trader.account_fills.return_value = rows[:100]
        asyncio.run(e.reconcile_live_fills(force=True))
        self.assertEqual(e.live_state()['liveVolumeUsd'], 999999)
        trader.account_fills.return_value = complete
        for _ in range(3):
            asyncio.run(e.reconcile_live_fills(force=True))
            lv = e.live_state()
            self.assertEqual(lv['liveVolumeUsd'], 60200)
            self.assertEqual(lv['liveDayVolumeUsd'], 100)
            self.assertEqual(lv['liveMakerVolumeUsd'], 60100)
            self.assertEqual(lv['liveFeesUsd'], 0.03)
            self.assertEqual(len(e.state['fills']), 300)
            self.assertTrue(e.state['halted'])
            self.assertNotIn('processedFillKeys', lv)
            e.state = json.loads(json.dumps(e.state))
        trader.account_fills.return_value = rows[:2]
        asyncio.run(e.reconcile_live_fills(force=True))
        self.assertEqual(e.live_state()['liveVolumeUsd'], 60200)
        self.assertIn('lastFillSyncError', e.live_state())
        trader.account_fills.return_value = rows + [dict(rows[-1], sequence=602)]
        asyncio.run(e.reconcile_live_fills(force=True))
        self.assertEqual(e.live_state()['liveDayVolumeUsd'], 200)
        self.assertAlmostEqual(e.live_state()['liveFeesUsd'], 0.06)

    def test_live_spread_takes_configured_two_dollar_profit_before_minimum_hold(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':1.1,'entry':99.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-1.1,'entry':101.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'closing')
        self.assertEqual(len(fake.limits), 2)
        self.assertIn('take-profit net', e.live_spread_state()['pairs'][0].get('closeReason', ''))

    def test_live_spread_does_not_timeout_close_negative_pair(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':101.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':99.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-100*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['phase'], 'open')
        self.assertEqual(fake.limits, [])
        self.assertEqual(fake.markets, [])

    def test_live_spread_choice_uses_multi_timeframe_relative_strength(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.market('BTC-USD')['meta']['priceAction'] = {'ret15mPct': -0.2, 'ret4hPct': -1.0, 'ret24hPct': -2.0}
        e.market('ETH-USD')['meta']['priceAction'] = {'ret15mPct': -0.1, 'ret4hPct': -0.5, 'ret24hPct': -1.0}
        choice = e.live_spread_choice()
        self.assertIsNotNone(choice)
        self.assertEqual(choice['long'], 'ETH-USD')
        self.assertEqual(choice['short'], 'BTC-USD')
        self.assertGreater(choice['scoreDiff'], 0.55)


    def test_hybrid_mean_reversion_can_reverse_direction_when_momentum_is_weak(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 0.4 if symbol == 'BTC-USD' else 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.pair_spread_metrics = lambda a, b: {'zscore': 1.8, 'driftZ': -0.2, 'meanReversion': 0.30, 'volRatio': 1.2, 'spreadVolBps': 40.0, 'enoughData': True, 'stability': 0.2}
        choice = e.live_spread_choice()
        self.assertIsNotNone(choice)
        self.assertEqual(choice['regimeMode'], 'mean-reversion')
        self.assertEqual(choice['long'], 'ETH-USD')
        self.assertEqual(choice['short'], 'BTC-USD')

    def test_hybrid_strong_aligned_momentum_stays_momentum(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 2.0 if symbol == 'BTC-USD' else 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.pair_spread_metrics = lambda a, b: {'zscore': 1.8, 'driftZ': 1.0, 'meanReversion': 0.30, 'volRatio': 1.2, 'spreadVolBps': 40.0, 'enoughData': True, 'stability': 0.2}
        choice = e.live_spread_choice()
        self.assertIsNotNone(choice)
        self.assertEqual(choice['regimeMode'], 'momentum')
        self.assertEqual(choice['long'], 'BTC-USD')
        self.assertEqual(choice['short'], 'ETH-USD')

    def test_overextended_momentum_spike_is_not_chased(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 2.0 if symbol == 'BTC-USD' else 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.pair_spread_metrics = lambda a, b: {'zscore': 3.5, 'driftZ': 2.0, 'meanReversion': 0.05, 'volRatio': 1.2, 'volExpansion': 1.8, 'spreadVolBps': 40.0, 'enoughData': True, 'stability': 0.0}
        self.assertIsNone(e.live_spread_choice())

    def test_pullback_continuation_gets_quality_bonus(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 2.0 if symbol == 'BTC-USD' else 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.pair_spread_metrics = lambda a, b: {'zscore': -1.5, 'driftZ': 0.8, 'meanReversion': 0.30, 'volRatio': 1.2, 'volExpansion': 1.0, 'spreadVolBps': 40.0, 'enoughData': True, 'stability': 0.2}
        pullback = e.live_spread_choice()
        e.pair_spread_metrics = lambda a, b: {'zscore': 0.0, 'driftZ': 0.8, 'meanReversion': 0.30, 'volRatio': 1.2, 'volExpansion': 1.0, 'spreadVolBps': 40.0, 'enoughData': True, 'stability': 0.2}
        flat = e.live_spread_choice()
        self.assertIsNotNone(pullback)
        self.assertIsNotNone(flat)
        self.assertGreater(pullback['quality'], flat['quality'])

    def test_spread_volatility_ratio_blocks_unbalanced_pair(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 2.0 if symbol == 'BTC-USD' else 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.pair_spread_metrics = lambda a, b: {'zscore': 0.0, 'driftZ': 1.0, 'meanReversion': 0.30, 'volRatio': 4.0, 'spreadVolBps': 40.0, 'enoughData': True, 'stability': 0.0}
        self.assertIsNone(e.live_spread_choice())

    def test_negative_pair_feedback_lowers_future_choice_quality(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': 0, 'score': 2.0 if symbol == 'BTC-USD' else 0.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        before = e.live_spread_choice()
        st = e.live_spread_state()
        st['closedPairs'] = [
            {'long':'BTC-USD','short':'ETH-USD','netUsd':-1.0,'regimeMode':'momentum'},
            {'long':'BTC-USD','short':'ETH-USD','netUsd':-1.2,'regimeMode':'momentum'},
            {'long':'BTC-USD','short':'ETH-USD','netUsd':-0.8,'regimeMode':'momentum'},
        ]
        after = e.live_spread_choice()
        self.assertIsNotNone(before)
        self.assertIsNotNone(after)
        self.assertLess(after['quality'], before['quality'])
        self.assertLess(after['feedbackAdjustment'], 0)

    def test_crypto_and_stock_legs_are_never_combined(self):
        from bot.engine import is_tradfi, market_group
        self.assertTrue(is_tradfi('NVDA-USD'))
        self.assertTrue(is_tradfi('QQQ-USD'))
        self.assertFalse(is_tradfi('PAXG-USD'))
        self.assertEqual(market_group('MU-USD'), 'tradfi')
        e, fake = self.make_live_spread_setup()
        e.config['liveCryptoPairs'] = ['BTC-USD/MSTR-USD']
        e.selected = ['BTC-USD', 'MSTR-USD']
        closes = [100 * (1.001 ** i) for i in range(30)]
        for sym, px in [('BTC-USD', 100.0), ('MSTR-USD', 50.0)]:
            e.update_ticker(sym, {'symbol': sym, 'markPrice': px, 'lastPrice': px, 'fundingRate': 0, 'quoteVolume': 1000000})
            e.market(sym)['book'] = book(sym)
            e.market(sym)['meta']['closes1h'] = closes
        scores = {'BTC-USD': 1.0, 'MSTR-USD': -1.0}
        e.direction_signal = lambda symbol: {'side': 1 if scores[symbol] > 0 else -1, 'score': scores[symbol], 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        self.assertIsNone(e.live_spread_choice())
        econ = e.live_spread_expected_economics({'long': 'QQQ-USD', 'short': 'US500-USD', 'first': 'US500-USD'}, 100.0)
        self.assertAlmostEqual(econ['takerCostUsd'], 0.035)

    def test_stock_pair_can_be_selected_when_it_has_better_quality(self):
        e, fake = self.make_live_spread_setup()
        e.selected = ['BTC-USD', 'ETH-USD', 'US500-USD', 'QQQ-USD']
        for sym in e.selected:
            e.update_ticker(sym, {'symbol': sym, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': 0, 'quoteVolume': 1000000})
            e.market(sym)['book'] = book(sym)
        scores = {'BTC-USD': -0.55, 'ETH-USD': -0.50, 'US500-USD': -1.0, 'QQQ-USD': 1.0}
        e.direction_signal = lambda symbol: {'side': 1 if scores[symbol] > 0 else -1, 'score': scores[symbol], 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        choice = e.live_spread_choice()
        self.assertIsNotNone(choice)
        self.assertEqual(choice['long'], 'QQQ-USD')
        self.assertEqual(choice['short'], 'US500-USD')
        self.assertEqual(choice['assetGroups'], ['tradfi'])


    def test_custom_pair_text_is_canonicalized_for_user_added_pairs(self):
        from bot.config import clean_pair_list
        self.assertEqual(clean_pair_list('BTC/ETH, sol/hype\nZEC/NEAR'), ['BTC-USD/ETH-USD', 'SOL-USD/HYPE-USD', 'ZEC-USD/NEAR-USD'])
        self.assertEqual(clean_pair_list(['MU-USD/SKHYNIX-USD', 'bad', 'BTC/BTC']), ['MU-USD/SKHYNIX-USD'])


    def test_spread_entry_economics_use_relative_volatility_not_fixed_takeprofit(self):
        e, fake = self.make_live_spread_setup()
        econ = e.live_spread_expected_economics({'long': 'ETH-USD', 'short': 'BTC-USD', 'first': 'BTC-USD'}, 250.0)
        # Fallback crypto relative volatility is 35 bps on combined gross, enough to cover
        # the hedge taker fee plus slippage at the user's aggressive $250 leg size.
        self.assertAlmostEqual(econ['spreadVolBps'], 35.0)
        self.assertGreater(econ['netTargetUsd'], 0.0)

    def test_scan_metrics_penalize_illiquid_and_high_risk_markets(self):
        e = self.make()
        good = e.scan_metrics('HYPE-USD', 2000000, {'markPrice': 10.0, 'lastPrice': 10.0, 'openInterest': 100000, 'fundingRate': 0.00001, 'regimeVol': 10})
        bad = e.scan_metrics('PUMP-USD', 10000, {'markPrice': 1.0, 'lastPrice': 1.0, 'openInterest': 1000, 'fundingRate': 0.00001, 'regimeVol': 70})
        self.assertGreater(good['score'], bad['score'])
        self.assertFalse(bad['eligible'])
        self.assertIn('illiquid: low 24h volume', bad['reasons'])
        self.assertIn('high regime volatility', bad['reasons'])

    def test_live_spread_economics_cover_taker_cost(self):
        e = self.make()
        econ = e.live_spread_expected_economics({'long': 'BTC-USD', 'short': 'ETH-USD'}, 100.0)
        self.assertAlmostEqual(econ['costUsd'], 0.0555)
        self.assertGreater(econ['netTargetUsd'], 0.02)

    def test_volume_mode_negative_evidence_does_not_veto_entry_economics(self):
        e = self.make()
        choice = {
            'long': 'BTC-USD', 'short': 'ETH-USD', 'first': 'BTC-USD',
            'expectedEvidenceZ': -1.0, 'expectedEvidenceSamples': 16, 'spreadSd': 0.01,
        }
        e.config['liveSpreadMode'] = 'current'
        strict = e.live_spread_expected_economics(choice, 100.0)
        self.assertTrue(strict['evidenceBased'])
        self.assertLess(strict['netTargetUsd'], 0.0)
        e.config['liveSpreadMode'] = 'volume'
        volume = e.live_spread_expected_economics(choice, 100.0)
        self.assertFalse(volume['evidenceBased'])
        self.assertGreater(volume['netTargetUsd'], 0.0)

    def test_live_spread_dynamic_target_respects_gross_exposure_cap(self):
        e = self.make()
        e.config['maxGrossUsd'] = 1500.0
        e.config['maxPerSymbolUsd'] = 500.0
        account = {'positions': [
            {'symbol': 'BTC-USD', 'size': 10, 'mark': 70, 'entry': 70},
            {'symbol': 'SOL-USD', 'size': -10, 'mark': 70, 'entry': 70},
        ]}
        target, detail = e.live_spread_dynamic_target({'long': 'ETH-USD', 'short': 'XRP-USD'}, 250.0, account)
        self.assertLessEqual(target, 50.0)
        self.assertGreater(target, 0)


    def test_live_spread_random_leg_size_stays_inside_configured_bounds(self):
        e = self.make()
        e.config['liveSpreadMinLegUsd'] = 123.0
        e.config['liveSpreadMaxLegUsd'] = 234.0
        values = [e.live_spread_random_leg_usd()[0] for _ in range(50)]
        self.assertTrue(all(123.0 <= x <= 234.0 for x in values))
        self.assertGreater(len(set(values)), 1)

    def test_live_spread_dynamic_target_does_not_go_below_user_minimum(self):
        e = self.make()
        e.config['maxGrossUsd'] = 250.0
        account = {'positions': []}
        target, detail = e.live_spread_dynamic_target({'long': 'ETH-USD', 'short': 'XRP-USD'}, 200.0, account, min_allowed_usd=150.0)
        self.assertEqual(target, 0.0)
        self.assertIn('below minimum', detail.get('reason', ''))

    def test_spread_fill_fallback_reconstructs_missing_closed_leg(self):
        e = self.make()
        close_ms = 1_700_000_000_000
        open_ms = close_ms - 30 * 60000
        spread = [{'long': 'ETH-USD', 'short': 'BTC-USD', 'closeTime': close_ms, 'holdMin': 30.0}]
        e.state['fills'] = [
            {'t': open_ms + 1000, 'symbol': 'ETH-USD', 'side': 'buy', 'qty': 1.0, 'price': 100.0, 'fee': 0.0, 'live': True, 'actual': True},
            {'t': close_ms - 1000, 'symbol': 'ETH-USD', 'side': 'sell', 'qty': 1.0, 'price': 101.0, 'fee': 0.0, 'live': True, 'actual': True},
            {'t': open_ms + 1000, 'symbol': 'BTC-USD', 'side': 'sell', 'qty': 2.0, 'price': 50.0, 'fee': 0.0, 'live': True, 'actual': True},
            {'t': close_ms - 1000, 'symbol': 'BTC-USD', 'side': 'buy', 'qty': 2.0, 'price': 49.0, 'fee': 0.10, 'live': True, 'actual': True},
        ]
        closed_rows = [{
            'symbol': 'ETH-USD', 'side': 'long', 'qty': 1.0, 'closeTime': close_ms,
            'holdMin': 30.0, 'netUsd': 1.0, 'closeTimeNs': close_ms * 1000000,
            'openTimeNs': open_ms * 1000000,
        }]
        rows = e.spread_pair_fill_fallback_rows(closed_rows, spread)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['symbol'], 'BTC-USD')
        self.assertEqual(rows[0]['side'], 'short')
        self.assertAlmostEqual(rows[0]['netUsd'], 1.9)
        self.assertTrue(rows[0]['syntheticFromFills'])

    def test_spread_preentry_risk_gate_blocks_immediate_derisk_conditions(self):
        e, fake = self.make_live_spread_setup()
        e.direction_signal = lambda symbol: {'side': -1 if symbol == 'BTC-USD' else 1, 'score': -2.0 if symbol == 'BTC-USD' else 2.0, 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.market('ETH-USD')['meta']['priceAction'] = {'ret15mPct': 0.0, 'ret1hPct': 1.2, 'ret4hPct': 1.5}
        e.market('BTC-USD')['meta']['priceAction'] = {'ret15mPct': 0.5, 'ret1hPct': 0.0, 'ret4hPct': 0.0}
        account = {'positions': [], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(fake.limits, [])
        self.assertGreater(float(e.live_spread_state().get('cooldownUntil') or 0), time.time())

    def test_extreme_volatility_alone_is_not_level3_without_thin_books(self):
        e = self.make()
        now = time.time()
        e.market('BTC-USD')['prices'] = [(now - 100, 100.0), (now - 50, 101.0), (now, 102.0)]
        pair = {'long': 'ETH-USD', 'short': 'BTC-USD', 'targetUsd': 100.0}
        risk = e.live_spread_risk_metrics(pair)
        self.assertTrue(risk['extremeVol'])
        self.assertFalse(risk['thinBooks'])
        self.assertFalse(risk['level3'])
        e.market('BTC-USD')['book'] = {'symbol': 'BTC-USD', 'levels': [[{'px': 99.0, 'sz': 0.05, 'n': 1}], [{'px': 101.0, 'sz': 0.05, 'n': 1}]]}
        risk = e.live_spread_risk_metrics(pair)
        self.assertTrue(risk['thinBooks'])
        self.assertTrue(risk['level3'])
        self.assertIn('thin books', risk['cause'])

    def test_second_close_leg_waits_then_reprices_before_taker_rescue(self):
        e, fake = self.make_live_spread_setup()
        e.config['liveSpreadLegCloseGraceSec'] = 18.0
        e.config['liveSpreadLegRepriceSec'] = 8.0
        st = e.live_spread_state()
        now = int(time.time() * 1000)
        pair = {'pairId': 'close-grace', 'phase': 'closing', 'long': 'ETH-USD', 'short': 'BTC-USD',
                'targetUsd': 25.0, 'estCostsUsd': 0.0, 'closeReason': 'take-profit net $2.00 after costs',
                'closeStartedAt': now, 'closeOrderIds': {'short': 'close-short'}, 'closeQty': {'long': 0.25, 'short': 0.25},
                'closePrices': {'long': 100.0, 'short': 100.0}, 'closeVolumeRecorded': {}}
        account = {'positions': [{'symbol': 'BTC-USD', 'size': -0.25, 'entry': 100.0, 'mark': 100.0}], 'openOrders': []}
        asyncio.run(e.evaluate_live_spread_closing(st, pair, account))
        self.assertEqual(fake.markets, [])
        self.assertEqual(fake.limits, [])
        pair['firstCloseLegFlatAt'] = now - 9000
        asyncio.run(e.evaluate_live_spread_closing(st, pair, account))
        self.assertEqual(len(fake.limits), 1)
        self.assertEqual(fake.limits[0]['tif'], 'ALO')
        self.assertTrue(fake.limits[0]['reduce_only'])
        self.assertIn(('BTC-USD', 'close-short'), fake.cancels)

    def test_second_close_leg_rescues_after_grace_expires(self):
        e, fake = self.make_live_spread_setup()
        st = e.live_spread_state()
        now = int(time.time() * 1000)
        pair = {'pairId': 'close-rescue', 'phase': 'closing', 'long': 'ETH-USD', 'short': 'BTC-USD',
                'targetUsd': 25.0, 'estCostsUsd': 0.0, 'closeReason': 'take-profit net $2.00 after costs',
                'closeStartedAt': now - 30000, 'firstCloseLegFlatAt': now - 20000,
                'closeOrderIds': {'short': 'close-short'}, 'closeQty': {'long': 0.25, 'short': 0.25},
                'closePrices': {'long': 100.0, 'short': 100.0}, 'closeVolumeRecorded': {}}
        account = {'positions': [{'symbol': 'BTC-USD', 'size': -0.25, 'entry': 100.0, 'mark': 100.0}], 'openOrders': []}
        asyncio.run(e.evaluate_live_spread_closing(st, pair, account))
        self.assertEqual(len(fake.limits), 1)
        self.assertEqual(fake.limits[0]['tif'], 'GTC')
        self.assertTrue(fake.limits[0]['reduce_only'])

    def test_legacy_reduced_pair_backfills_realized_loss_from_original_quantities(self):
        e = self.make()
        pair = {'long': 'ETH-USD', 'short': 'BTC-USD', 'first': 'BTC-USD', 'firstSide': -1,
                'entryQty': 0.25, 'hedgeQty': 0.25}
        account = {'positions': [
            {'symbol': 'ETH-USD', 'size': 0.125, 'entry': 100.0, 'mark': 90.0},
            {'symbol': 'BTC-USD', 'size': -0.25, 'entry': 100.0, 'mark': 100.0},
        ], 'openOrders': []}
        legs, total, gross = e.live_spread_metrics(pair, account)
        self.assertAlmostEqual(float(pair.get('realizedPnlUsd') or 0), -1.25)
        self.assertAlmostEqual(total, -2.5)
        self.assertTrue(pair.get('realizedBackfilled'))

    def test_profit_close_requires_size_scaled_execution_cushion(self):
        e = self.make()
        e.config['liveSpreadExitBufferUsd'] = 0.15
        e.config['liveSpreadCloseRiskBps'] = 3.0
        pair = {'long': 'ETH-USD', 'short': 'BTC-USD'}
        legs = {
            'long': {'symbol': 'ETH-USD', 'qty': 7.0, 'mark': 100.0},
            'short': {'symbol': 'BTC-USD', 'qty': -7.0, 'mark': 100.0},
        }
        required = e.live_spread_required_profit_close_net(pair, legs)
        self.assertAlmostEqual(required, 0.15 + 700.0 * (3.5 + 3.0) / 10000.0)

    def test_leverage_restore_is_delayed_but_reduction_is_immediate(self):
        import types
        e = self.make()
        calls = []
        class Trader:
            async def set_leverage(self, symbol, lev):
                calls.append((symbol, lev))
        e.live_trader = Trader()
        e.config['liveLeverage'] = 20.0
        asyncio.run(e.ensure_live_leverage('BTC-USD'))
        self.assertEqual(calls[-1], ('BTC-USD', 20.0))
        now = time.time()
        e.market('BTC-USD')['prices'] = [(now - 100, 100.0), (now - 50, 100.25), (now, 100.5)]
        asyncio.run(e.ensure_live_leverage('BTC-USD'))
        self.assertEqual(calls[-1], ('BTC-USD', 8.0))
        e.market('BTC-USD')['prices'] = [(now - 100, 100.0), (now - 50, 100.005), (now, 100.01)]
        asyncio.run(e.ensure_live_leverage('BTC-USD'))
        self.assertEqual(calls[-1], ('BTC-USD', 8.0))
        lv = e.live_state()
        lv['leverageSetAt']['BTC-USD'] = time.time() - 700
        asyncio.run(e.ensure_live_leverage('BTC-USD'))
        self.assertEqual(calls[-1], ('BTC-USD', 20.0))

    def test_favorable_divergence_does_not_trigger_derisk(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':100.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.market('ETH-USD')['meta']['priceAction'] = {'ret15mPct': 0.5}
        e.market('BTC-USD')['meta']['priceAction'] = {'ret15mPct': 0.0}
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-600)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(fake.markets, [])
        self.assertFalse((e.live_spread_state()['pairs'][0]).get('deRisked'))

    def test_time_stop_closes_after_max_hold_at_configured_positive_threshold(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        e.market('ETH-USD')['book'] = book('ETH-USD', 99.95, 100.05)
        e.market('BTC-USD')['book'] = book('BTC-USD', 99.95, 100.05)
        account = {'positions': [
            {'symbol':'ETH-USD','size':1.0,'entry':99.5,'mark':100.0},
            {'symbol':'BTC-USD','size':-1.0,'entry':100.5,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadTakeProfitUsd'] = 2.0
        e.config['liveSpreadMaxHoldHours'] = 2.0
        e.config['liveSpreadTimeStopMinProfitUsd'] = 0.5
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-3*3600)*1000),'targetUsd':100.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        pair = e.live_spread_state()['pairs'][0]
        self.assertEqual(pair.get('phase'), 'closing')
        self.assertIn('time stop positive net', pair.get('closeReason') or '')

    def test_time_stop_waits_when_positive_but_below_configured_threshold(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        e.market('ETH-USD')['book'] = book('ETH-USD', 99.95, 100.05)
        e.market('BTC-USD')['book'] = book('BTC-USD', 99.95, 100.05)
        account = {'positions': [
            {'symbol':'ETH-USD','size':1.0,'entry':99.9,'mark':100.0},
            {'symbol':'BTC-USD','size':-1.0,'entry':100.1,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadTakeProfitUsd'] = 2.0
        e.config['liveSpreadMaxHoldHours'] = 2.0
        e.config['liveSpreadTimeStopMinProfitUsd'] = 0.5
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-3*3600)*1000),'targetUsd':100.0,'estCostsUsd':0.0,'rescueTs':{}})
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(e.live_spread_state()['pairs'][0].get('phase'), 'open')
        self.assertEqual(fake.limits, [])

    def test_spread_realized_pnl_is_carried_after_half_derisk(self):
        e, fake = self.make_live_spread_setup()
        pair = {'long':'ETH-USD','short':'BTC-USD'}
        account = {'positions': [
            {'symbol':'ETH-USD','size':1.0,'entry':100.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-1.0,'entry':100.0,'mark':100.0},
        ]}
        legs, total, _ = e.live_spread_metrics(pair, account)
        self.assertAlmostEqual(total, 0.0)
        account['positions'] = [
            {'symbol':'ETH-USD','size':0.5,'entry':100.0,'mark':99.0},
            {'symbol':'BTC-USD','size':-0.5,'entry':100.0,'mark':101.0},
        ]
        e.market('ETH-USD')['ticker']['markPrice'] = 99.0
        e.market('BTC-USD')['ticker']['markPrice'] = 101.0
        e.market('ETH-USD')['book'] = book('ETH-USD', 98.95, 99.05)
        e.market('BTC-USD')['book'] = book('BTC-USD', 100.95, 101.05)
        legs, total, _ = e.live_spread_metrics(pair, account)
        self.assertAlmostEqual(float(pair.get('realizedPnlUsd') or 0), -1.0)
        self.assertAlmostEqual(total, -2.0)

    def test_high_beta_momentum_is_not_chased_when_spread_already_stretched(self):
        e, fake = self.make_live_spread_setup()
        e.config['liveCryptoPairs'] = ['SOL-USD/HYPE-USD']
        e.selected = ['SOL-USD', 'HYPE-USD']
        for sym in e.selected:
            e.update_ticker(sym, {'symbol': sym, 'markPrice': 100.0, 'lastPrice': 100.0, 'fundingRate': 0, 'quoteVolume': 1000000})
            e.market(sym)['book'] = book(sym)
        scores = {'SOL-USD': 0.0, 'HYPE-USD': 1.2}
        e.direction_signal = lambda symbol: {'side': 0, 'score': scores[symbol], 'imbalance': 0.0, 'momentumBps': 0.0, 'fundingBias': 0.0}
        e.pair_spread_metrics = lambda a, b: {'zscore': -1.9, 'driftZ': -1.0, 'meanReversion': 0.05, 'volRatio': 1.3, 'volExpansion': 1.1, 'spreadVolBps': 55.0, 'enoughData': True, 'stability': 0.0}
        self.assertIsNone(e.live_spread_choice())

    def test_post_fill_risk_gate_rescues_before_market_hedge(self):
        e, fake = self.make_live_spread_setup()
        account = {'positions': [{'symbol': 'BTC-USD', 'size': -0.25, 'entry': 100.0, 'mark': 100.0}], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        st = e.live_spread_state()
        pair = {'pairId': 'entry-risk', 'phase': 'entry', 'long': 'ETH-USD', 'short': 'BTC-USD', 'first': 'BTC-USD', 'targetUsd': 25.0, 'estCostsUsd': 0.0}
        st['pairs'] = [pair]
        e.market('ETH-USD')['meta']['priceAction'] = {'ret15mPct': 0.0}
        e.market('BTC-USD')['meta']['priceAction'] = {'ret15mPct': 0.5}
        asyncio.run(e.evaluate_live_mm())
        self.assertEqual(fake.markets, [])
        self.assertEqual(pair.get('phase'), 'closing')
        self.assertIn('post-fill risk gate', pair.get('closeReason') or '')
        self.assertEqual(len(fake.limits), 1)
        self.assertTrue(fake.limits[0]['reduce_only'])

    def test_invalidation_breakeven_exit_uses_positive_recovery(self):
        import time as _time
        e, fake = self.make_live_spread_setup()
        account = {'positions': [
            {'symbol':'ETH-USD','size':0.25,'entry':99.0,'mark':100.0},
            {'symbol':'BTC-USD','size':-0.25,'entry':101.0,'mark':100.0},
        ], 'openOrders': []}
        async def acct(force=False):
            return account
        e.live_account = acct
        e.config['liveSpreadTakeProfitUsd'] = 2.0
        e.config['liveSpreadExitBufferUsd'] = 0.01
        e.config['liveSpreadBreakevenArmLossUsd'] = 2.0
        st = e.live_spread_state()
        st.update({'phase':'open','long':'ETH-USD','short':'BTC-USD','openedAt':int((_time.time()-20*60)*1000),'targetUsd':25.0,'estCostsUsd':0.0,'rescueTs':{},'worstNetUsd':-2.3})
        asyncio.run(e.evaluate_live_mm())
        pair = e.live_spread_state()['pairs'][0]
        self.assertEqual(pair.get('phase'), 'closing')
        self.assertIn('invalidation breakeven', pair.get('closeReason') or '')

    def test_public_mode_reflects_live_readiness(self):
        import types
        e = self.make()
        self.assertEqual(e.public_state()['mode'], 'paper')
        e.config['liveTradingEnabled'] = True
        self.assertEqual(e.public_state()['mode'], 'live-blocked')
        e.wallet_store = types.SimpleNamespace(owner='owner')
        e.live_trader = object()
        e.wallet_status = {'authorized': True}
        self.assertEqual(e.public_state()['mode'], 'live')


if __name__ == '__main__':
    unittest.main()
