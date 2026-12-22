"""BULK owner-wallet approval flow.

The bot owns only a trade-only agent key in /data/agent.key. The user's wallet signs an
off-chain agentWalletCreation message; the agent can place/cancel orders but cannot withdraw.
An agent approved on the master account can trade the master or any of its BULK sub-accounts.
"""
import base64
import json
import math
import os
import secrets
import time

import aiohttp
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from .config import DATA_DIR

REST = 'https://mainnet-api1.bulk.trade/api/v1'
MODE = 'offchain'
NPT = ZoneInfo('Asia/Kathmandu')


def weekly_volume_window(now=None):
    """Aura week boundaries: Saturday 6:45 PM Nepal time."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    now = now.astimezone(NPT)
    days_since_sat = (now.weekday() - 5) % 7
    start = (now - timedelta(days=days_since_sat)).replace(hour=18, minute=45, second=0, microsecond=0)
    if now < start:
        start -= timedelta(days=7)
    end = start + timedelta(days=7)
    return start, end


def fill_timestamp_ns(value):
    ts = int(value or 0)
    if ts <= 0:
        return 0
    if ts < 10**11:  # seconds
        return ts * 10**9
    if ts < 10**14:  # milliseconds
        return ts * 10**6
    if ts < 10**17:  # microseconds
        return ts * 10**3
    return ts


async def account_history(user, kind):
    """Return complete pages or fail without publishing a partial total."""
    payload = {'type': kind, 'user': user}
    cursors = set()
    rows = []
    async with aiohttp.ClientSession() as session:
        while True:
            async with session.post(REST + '/account', json=payload, timeout=12) as response:
                response.raise_for_status()
                data = await response.json()
            if isinstance(data, list):
                return rows + data
            if not isinstance(data, dict) or data.get('error') or not isinstance(data.get('data'), list):
                raise ValueError(f'Invalid BULK {kind} history')
            rows.extend(data['data'])
            page = data.get('page') or {}
            if not page.get('hasMore'):
                return rows
            cursor = page.get('nextCursor')
            if not cursor or cursor in cursors or not data['data']:
                raise ValueError(f'Incomplete BULK {kind} history')
            cursors.add(cursor)
            payload['cursor'] = cursor


async def account_fill_history(user):
    return await account_history(user, 'fills')


def account_executions(rows, account, start_ns, end_ns=None):
    seen = set()
    for x in rows or []:
        if not account or account not in (x.get('maker'), x.get('taker')):
            continue
        ts = fill_timestamp_ns(x.get('timestamp'))
        if ts < start_ns or (end_ns is not None and ts >= end_ns):
            continue
        qty = abs(float(x.get('amount') or 0))
        price = float(x.get('price') or 0)
        fee = -float(x.get('fee') or 0)
        if not math.isfinite(qty * price) or not math.isfinite(fee):
            raise ValueError('Invalid BULK execution')
        if qty * price <= 0:
            continue
        key = (ts, str(x.get('sequence')), x.get('symbol'), str(x.get('orderIdMaker')),
               str(x.get('orderIdTaker')), qty, price)
        if key in seen:
            continue
        seen.add(key)
        yield {
            't': ts // 1_000_000, 'timestampNs': ts, 'sequence': x.get('sequence'),
            'symbol': x.get('symbol'), 'side': 'buy' if x.get('isBuy') else 'sell',
            'qty': qty, 'price': price, 'notional': qty * price, 'fee': fee,
            'maker': x.get('maker') == account,
        }


def summarize_fill_volume(rows, account, start_ns, end_ns):
    out = {'volumeUsd': 0.0, 'makerVolumeUsd': 0.0, 'takerVolumeUsd': 0.0, 'fills': 0}
    for fill in account_executions(rows, account, start_ns, end_ns):
        out['fills'] += 1
        out['volumeUsd'] += fill['notional']
        out['makerVolumeUsd' if fill['maker'] else 'takerVolumeUsd'] += fill['notional']
    return out


def normalize_subaccounts(rows):
    out = []
    for row in rows or []:
        if isinstance(row, dict):
            pk = row.get('pubkey') or row.get('pubKey') or row.get('account') or row.get('address')
            name = row.get('name') or row.get('label') or ''
        else:
            pk = str(row)
            name = ''
        if pk:
            out.append({'pubkey': pk, 'name': name})
    return out


class WalletStore:
    def __init__(self, data_dir=DATA_DIR):
        import bulk_keychain as bk
        self.bk = bk
        self.data_dir = str(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.key_path = os.path.join(self.data_dir, 'agent.key')
        self.path = os.path.join(self.data_dir, 'wallet.json')
        if not os.path.exists(self.key_path):
            fd = os.open(self.key_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w') as f:
                f.write(bk.Keypair().to_base58())
        with open(self.key_path) as f:
            self.agent_secret = f.read().strip()
        self.agent = bk.Keypair.from_base58(self.agent_secret).pubkey
        try:
            with open(self.path) as f:
                self.w = json.load(f)
        except Exception:
            self.w = {}
        self.pending = {}

    @property
    def owner(self):
        return self.w.get('owner', '')

    @property
    def connected(self):
        return bool(self.owner)

    @property
    def sub_account(self):
        """Selected BULK sub-account pubkey; empty means the master account."""
        return self.w.get('sub_account', '')

    @property
    def trading_account(self):
        return self.sub_account or self.owner

    def set_sub_account(self, pubkey):
        pubkey = (pubkey or '').strip()
        if pubkey and not self.bk.validate_pubkey(pubkey):
            raise ValueError('not a valid Solana/BULK account address')
        if not self.connected:
            raise ValueError('connect a wallet first')
        if pubkey:
            self.w['sub_account'] = pubkey
        else:
            self.w.pop('sub_account', None)
        self._save()

    def _save(self):
        tmp = self.path + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(self.w, f)
        os.replace(tmp, self.path)

    def prepare(self, owner, revoke=False):
        owner = (owner or '').strip()
        if not self.bk.validate_pubkey(owner):
            raise ValueError('not a valid Solana/BULK wallet address')
        prepared = self.bk.prepare_agent_wallet(self.agent, bool(revoke), 'mainnet', owner)
        wallet = self.bk.prepare_wallet_message(prepared, MODE)
        now = time.time()
        self.pending = {k: v for k, v in self.pending.items() if now - v['ts'] < 600}
        rid = secrets.token_urlsafe(12)
        self.pending[rid] = {'wallet': wallet, 'owner': owner, 'revoke': bool(revoke), 'ts': now}
        return {
            'id': rid,
            'messageBase64': base64.b64encode(bytes(wallet['message_bytes'])).decode(),
            'text': wallet.get('clear_sign_message'),
            'agent': self.agent,
            'owner': owner,
        }

    async def submit(self, rid, signature_b58):
        p = self.pending.pop(rid, None)
        if not p:
            raise ValueError('approval request expired; start again')
        signed = self.bk.finalize_wallet_message(p['wallet'], signature_b58)
        actions = signed['actions']
        body = {
            'actions': json.loads(actions) if isinstance(actions, str) else actions,
            'nonce': signed['nonce'],
            'account': signed['account'],
            'signer': signed['signer'],
            'signature': signed['signature'],
        }
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/order', json=body, headers={'x-bulk-sig-mode': MODE}, timeout=15) as r:
                data = await r.json()
        if data.get('status') != 'ok':
            raise ValueError('BULK rejected the approval: ' + json.dumps(data)[:300])
        if p['revoke']:
            if self.w.get('owner') == p['owner']:
                self.w = {}
        else:
            sub = self.w.get('sub_account', '') if self.w.get('owner') == p['owner'] else ''
            self.w = {
                'owner': p['owner'],
                'network': 'mainnet',
                'connected': int(time.time() * 1000),
                **({'sub_account': sub} if sub else {}),
            }
        self._save()
        return {'ok': True, 'owner': self.owner}

    def disconnect(self):
        self.w = {}
        self._save()

    async def full_account_raw(self, user):
        async with aiohttp.ClientSession() as s:
            async with s.post(REST + '/account', json={'type': 'fullAccount', 'user': user}, timeout=12) as r:
                data = await r.json()
        return (data[0].get('fullAccount') if isinstance(data, list) and data else {}) or {}

    @staticmethod
    def normalize_account(acc):
        margin = acc.get('margin') or {}
        positions = []
        for p in acc.get('positions') or []:
            try:
                size = float(p.get('size') or 0)
                if abs(size) > 0:
                    positions.append({
                        'symbol': p.get('symbol'), 'size': size, 'entry': float(p.get('price') or 0),
                        'mark': float(p.get('fairPrice') or p.get('price') or 0),
                        'unrealizedPnl': float(p.get('unrealizedPnl') or 0),
                        'fees': float(p.get('fees') or 0),
                        'funding': float(p.get('funding') or 0),
                        'leverage': float(p.get('leverage') or 0),
                        'protection': p.get('protection'),
                    })
            except Exception:
                pass
        return {
            'equity': float(margin.get('totalMargin') or 0) + float(margin.get('unrealizedPnl') or 0),
            'available': float(margin.get('availableMargin') or 0),
            'positions': positions,
            'openOrders': acc.get('openOrders') or [],
            'subAccounts': normalize_subaccounts(acc.get('subAccounts')),
        }

    async def account_for(self, user):
        try:
            return self.normalize_account(await self.full_account_raw(user))
        except Exception as e:
            return {'error': str(e)}

    async def account_fills_for(self, user):
        return await account_fill_history(user)

    async def authorized(self):
        if not self.owner:
            return False
        try:
            acc = await self.full_account_raw(self.owner)
            agents = acc.get('authorizedAgentWallets') or []
            keys = {a if isinstance(a, str) else str(a.get('pubkey') or a.get('agent') or a.get('a') or '') for a in agents}
            return self.agent in keys
        except Exception:
            return None

    async def account(self):
        """Normalized account for the selected trading account, with master subaccounts attached."""
        if not self.owner:
            return None
        master = await self.account_for(self.owner)
        selected = master
        if self.sub_account:
            selected = await self.account_for(self.sub_account)
        if selected is None:
            return None
        out = dict(selected)
        if 'error' not in master:
            out['subAccounts'] = master.get('subAccounts') or []
            out['masterEquity'] = master.get('equity')
        elif self.sub_account and 'error' in selected:
            out['masterError'] = master.get('error')
        out['accountPubkey'] = self.trading_account
        out['accountType'] = 'subaccount' if self.sub_account else 'master'
        return out

    async def status(self):
        return {
            'connected': self.connected,
            'owner': self.owner,
            'agent': self.agent,
            'network': self.w.get('network') or 'mainnet',
            'connectedAt': self.w.get('connected'),
            'authorized': await self.authorized(),
            'subAccount': self.sub_account,
            'tradingAccount': self.trading_account,
            'account': await self.account(),
        }
