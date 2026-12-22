"""Minimal BULK live execution client.

Every order is signed by the bot's trade-only agent for the connected owner account.
Live trading is never enabled implicitly; engine config gates all calls into this client.
"""
import time
import struct

import aiohttp

REST = 'https://mainnet-api1.bulk.trade/api/v1'

B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'

def base58_decode(text):
    n = 0
    for c in text:
        n = n * 58 + B58.index(c)
    raw = n.to_bytes((n.bit_length() + 7) // 8, 'big') if n else b''
    return b'\x00' * (len(text) - len(text.lstrip('1'))) + raw

def user_settings_message(settings, nonce, account, domain='mainnet'):
    parts = [struct.pack('<Q', 1), struct.pack('<I', 18), struct.pack('<Q', len(settings))]
    for symbol, leverage in settings:
        key = symbol.encode()
        parts += [struct.pack('<Q', len(key)), key, struct.pack('<d', float(leverage))]
    parts += [struct.pack('<Q', int(nonce)), base58_decode(account), bytes([1 if domain == 'mainnet' else 2])]
    return b''.join(parts)


def order_item(symbol, is_buy, qty, price=0.0, kind='market', reduce_only=False, tif='GTC', slippage_bps=None):
    if kind == 'limit':
        return {
            'type': 'order', 'symbol': symbol, 'is_buy': bool(is_buy), 'price': float(price), 'size': float(qty),
            'reduce_only': bool(reduce_only), 'iso': False, 'order_type': {'type': 'limit', 'tif': tif},
        }
    item = {
        'type': 'order', 'symbol': symbol, 'is_buy': bool(is_buy), 'price': 0.0, 'size': float(qty),
        'reduce_only': bool(reduce_only), 'iso': False, 'order_type': {'type': 'market', 'is_market': True},
    }
    if slippage_bps:
        item['slippage'] = float(slippage_bps)
    return item


class LiveTrader:
    def __init__(self, wallet_store):
        import bulk_keychain as bk
        self.bk = bk
        self.wallet = wallet_store
        self.signer = bk.Signer.from_base58(wallet_store.agent_secret, 'mainnet')

    @property
    def account(self):
        return getattr(self.wallet, 'trading_account', '') or self.wallet.owner

    def sign(self, item):
        prepared = self.bk.prepare_order(item, 'mainnet', self.account, self.signer.pubkey, time.time_ns())
        return self.signer.sign_prepared(prepared)

    async def submit(self, tx):
        body = {k: tx[k] for k in ('actions', 'nonce', 'account', 'signer', 'signature')}
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/order', json=body, timeout=15) as r:
                text = await r.text()
        try:
            data = __import__('json').loads(text)
        except Exception:
            raise RuntimeError(f'BULK order HTTP response was not JSON: {text[:160]}')
        if data.get('status') != 'ok':
            raise RuntimeError('BULK rejected order: ' + str(data)[:300])
        statuses = (((data.get('response') or {}).get('data') or {}).get('statuses')) or []
        return {'ok': True, 'orderId': tx.get('order_id'), 'statuses': statuses, 'raw': data}

    async def place_limit(self, symbol, is_buy, qty, price, reduce_only=False, tif='ALO'):
        if not self.account:
            raise RuntimeError('wallet not connected')
        return await self.submit(self.sign(order_item(symbol, is_buy, qty, price, 'limit', reduce_only, tif)))

    async def place_market(self, symbol, is_buy, qty, reduce_only=False, slippage_bps=30):
        if not self.account:
            raise RuntimeError('wallet not connected')
        return await self.submit(self.sign(order_item(symbol, is_buy, qty, kind='market', reduce_only=reduce_only, slippage_bps=slippage_bps)))

    async def place_stop(self, symbol, trigger_above, qty, trigger_price, limit_price=None, slippage_bps=None):
        """Place a BULK stop trigger close order.

        Python bulk-keychain encodes `is_buy` as trigger direction (true = trigger above),
        not as the closing side. This mirrors the AI bot's verified protection-order format.
        """
        if not self.account:
            raise RuntimeError('wallet not connected')
        item = {
            'type': 'stop', 'symbol': symbol, 'is_buy': bool(trigger_above), 'size': float(qty),
            'trigger_price': float(trigger_price), 'iso': False,
        }
        if limit_price:
            item['limit_price'] = float(limit_price)
        elif slippage_bps:
            item['slippage'] = float(slippage_bps)
        return await self.submit(self.sign(item))

    async def order_status(self, symbol, order_id):
        """Read-only conditional/order status reconciliation by exchange order id."""
        if not self.account or not order_id:
            return {'state': 'unknown'}
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/account', json={'type': 'openOrders', 'user': self.account}, timeout=12) as r:
                data = await r.json()
        for od in data or []:
            o = od.get('openOrder') if isinstance(od, dict) and isinstance(od.get('openOrder'), dict) else od
            if str((o or {}).get('orderId') or '') == str(order_id):
                return {'state': 'trigger_pending' if o.get('trigger') else 'resting', 'order': o}
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/account', json={'type': 'orderHistory', 'user': self.account, 'limit': 200}, timeout=12) as r:
                hist = await r.json()
        for o in (hist or {}).get('data') or []:
            if str(o.get('orderId') or '') == str(order_id):
                status = str(o.get('status') or '')
                if status in ('resting', 'working'):
                    return {'state': 'trigger_pending' if o.get('trigger') else 'resting', 'order': o}
                if status == 'triggered':
                    return {'state': 'triggered', 'order': o}
                if status == 'filled':
                    return {'state': 'filled', 'order': o}
                return {'state': 'terminal', 'status': status, 'order': o}
        return {'state': 'missing'}

    async def account_fills(self):
        if not self.account:
            raise RuntimeError('wallet not connected')
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/account', json={'type': 'fills', 'user': self.account}, timeout=12) as r:
                data = await r.json()
        if isinstance(data, dict):
            return data.get('data') or []
        return data or []

    async def account_positions_history(self):
        if not self.account:
            raise RuntimeError('wallet not connected')
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/account', json={'type': 'positions', 'user': self.account}, timeout=12) as r:
                data = await r.json()
        if isinstance(data, dict):
            return data.get('data') or []
        return data or []

    async def cancel(self, symbol, order_id):
        return await self.submit(self.sign({'type': 'cancel', 'symbol': symbol, 'order_id': order_id}))

    async def cancel_all(self, symbols=None):
        return await self.submit(self.sign({'type': 'cancel_all', **({'symbols': symbols} if symbols else {})}))

    async def set_leverage(self, symbol, leverage=1.0):
        # bulk-keychain's sign_user_settings uses the signer as account; agent signing needs
        # the owner account in the canonical wincode bytes, so encode them explicitly.
        nonce = time.time_ns()
        settings = [(symbol, float(leverage))]
        message = user_settings_message(settings, nonce, self.account, 'mainnet')
        tx = {
            'actions': [{'updateUserSettings': {'m': {symbol: float(leverage)}}}],
            'nonce': nonce,
            'account': self.account,
            'signer': self.signer.pubkey,
            'signature': self.signer.sign_bytes(message),
        }
        return await self.submit(tx)

    async def account_snapshot(self):
        return await self.wallet.account()
