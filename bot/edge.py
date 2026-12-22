"""BULK Edge: isolated paper engine and strictly read-only live readiness service."""
import argparse
import asyncio
import fcntl
import json
import math
import os
import stat
import time
from pathlib import Path

from aiohttp import ClientSession, web

from . import config, engine
from .cost_first import CostFirstPaper
from .news import NewsGuard
from .v2 import make_app
from .wallet import REST, WalletStore, normalize_subaccounts

BRAND = 'BULK Edge'
MARKER = 'bulk-edge-v1'
LOCKED = 'Live orders locked pending explicit approval and exchange validation'
CAPITAL = 1000.
GROSS = 800.
PER_SYMBOL = 200.


def validate_state(path):
    """Never silently reset an unreadable ledger or adopt another bot's data."""
    if not path.exists():
        return
    if path.is_symlink():
        raise ValueError('State may not be a symlink')
    state = json.loads(path.read_text())
    if (not isinstance(state, dict) or state.get('edgeInstance') != MARKER
            or state.get('version') != 1 or state.get('startingEquityUsd') != CAPITAL):
        raise ValueError('Refusing foreign or incompatible paper state')
    for k in ('lots','pairs','fills','closedPairs'):
        if not isinstance(state.get(k),list):
            raise ValueError('Invalid ledger '+k)


def open_instance(path):
    """Require a dedicated absolute directory, durable marker and exclusive lock."""
    path = Path(path)
    if not path.is_absolute() or path.name != 'bulk-edge-data' or path.is_symlink():
        raise ValueError('Use a dedicated absolute .../bulk-edge-data directory')
    if path.resolve() != path or path.resolve() == Path('/data'):
        raise ValueError('Refusing aliased or production directory')
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if stat.S_IMODE(path.stat().st_mode)&0o077:
        raise ValueError('Data directory must be private (chmod 700)')
    lock_path = path/'.edge.lock'
    fd = os.open(lock_path, os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW, 0o600)
    lock = os.fdopen(fd,'w')
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        marker = path/'.edge-instance'
        allowed = {'.edge.lock','.edge-instance','paper-state.json','paper-state.tmp'}
        if any(p.name not in allowed or p.is_symlink() for p in path.iterdir()):
            raise ValueError('Foreign files in Edge data directory; use an empty directory')
        if marker.exists():
            if marker.read_text().strip()!=MARKER:
                raise ValueError('Foreign instance marker')
            if not (path/'paper-state.json').exists():
                raise ValueError('Marked instance has no ledger; investigate manually')
        else:
            if any(p.name!='.edge.lock' for p in path.iterdir()):
                raise ValueError('Refusing unmarked nonempty directory')
        validate_state(path/'paper-state.json')
        return path,lock
    except BaseException:
        lock.close()
        raise


class EdgePaper(CostFirstPaper):
    """Fixed independent risk envelope; live credentials are never read."""
    def __init__(self, path):
        path = Path(path)
        # These globals are used by the inherited engine, so run in its own process.
        config.DATA_DIR = path
        config.CONFIG_FILE = path/'config.json'
        engine.STATE_FILE = path/'paper-state.json'
        super().__init__()
        self.config.update(paperEquityUsd=CAPITAL, maxGrossUsd=GROSS,
            maxPerSymbolUsd=PER_SYMBOL, liveSpreadMaxLegUsd=PER_SYMBOL,
            liveSpreadMaxPairs=2, maxDailyLossPct=1., maxDrawdownPct=5.,
            oneWayMode=True, liveLeverage=1., liveTradingEnabled=False,
            makerEnabled=False,dnEnabled=False,paceEnabled=False,
            liveSpreadUseTradFi=True,newsGuardEnabled=True)
        self.state['edgeInstance']=MARKER
        self.state['auditVariant']='edge'
        self.state['auditResearch']=True
        self.state['startingEquityUsd']=CAPITAL
        self.live_readiness={'state':'locked','reason':LOCKED}
        self.edge=True
        self.resume_required=False
        self.save(force=True)
        (path/'.edge-instance').write_text(MARKER+'\n')

    def live_ready(self):
        return False

    def update_config(self, patch):
        return False

    def blocked_reason(self, symbol=None):
        if self.news_guard is None:
            return 'News feed not configured'
        if (self.news_guard.last_error or
            time.time()-self.news_guard.last_fetch>1800):
            return 'News feed stale or unavailable'
        return super().blocked_reason(symbol)

    def enter(self,row):
        # In addition to all strategy gates, stop if local risk or capacity changed.
        if not self.active() or self.state.get('flattenPending') or len(self.state['pairs'])>=self.config['liveSpreadMaxPairs']:
            return
        super().enter(row)

    def tick(self):
        self.config['liveTradingEnabled']=False
        self.wallet_store=self.live_trader=None
        if self.pending and (self.blocked_reason() or not self.ws_connected):
            self.pending=None
            self.count('cancelled')
        super().tick()

    def check_maker_fill(self,symbol,trade):
        if not self.ws_connected:
            return
        super().check_maker_fill(symbol,trade)
        # Persist actual simulated fills promptly rather than waiting for periodic save.
        if self._dirty:
            self.save()


def pubkey(value):
    from .live import base58_decode
    try:
        return isinstance(value,str) and 32<=len(value)<=44 and len(base58_decode(value))==32
    except ValueError:
        return False


async def full_account(session, key):
    async with session.post(REST+'/account',json={'type':'fullAccount','user':key},
                            timeout=12) as r:
        r.raise_for_status()
        data=await r.json()
    if not isinstance(data,list) or len(data)!=1 or not isinstance(data[0],dict):
        raise ValueError('Unexpected exchange account response')
    acc=data[0].get('fullAccount')
    if not isinstance(acc,dict) or not isinstance(acc.get('margin'),dict):
        raise ValueError('Account snapshot incomplete')
    if not isinstance(acc.get('positions'),list) or not isinstance(acc.get('openOrders'),list):
        raise ValueError('Position/order inventory missing')
    return acc


async def live_preflight(owner,account,devin,session):
    """Read-only account checks, no signer, private key, order or settings endpoint."""
    result={'state':'locked','reason':LOCKED,'checks':{}}
    checks=result['checks']
    checks['distinctPublicAccounts']=all(map(pubkey,(owner,account,devin))) and account not in (owner,devin)
    if not checks['distinctPublicAccounts']:
        return result
    master=await full_account(session,owner)
    selected=await full_account(session,account)
    checks['dedicatedSubaccount']=account in {s['pubkey'] for s in normalize_subaccounts(master.get('subAccounts'))}
    checks['flat']=not selected['positions'] and not selected['openOrders']
    normalized=WalletStore.normalize_account(selected)
    equity=normalized['equity']
    checks['capitalWithinBudget']=math.isfinite(equity) and 0<equity<=CAPITAL
    checks['availableMargin']=math.isfinite(normalized['available']) and normalized['available']>=GROSS
    result['accountEquity']=equity if math.isfinite(equity) else None
    result['preflightPassed']=all(checks.values())
    return result


async def readiness_worker(desk,kind,news_url):
    desk.news_guard=NewsGuard(news_url)
    while True:
        try:
            await desk.news_guard.update()
            if kind=='both':
                async with ClientSession() as session:
                    desk.live_readiness=await live_preflight(
                        os.getenv('EDGE_OWNER',''),os.getenv('EDGE_LIVE_ACCOUNT',''),
                        os.getenv('EDGE_DEVIN_ACCOUNT',''),session)
        except Exception:
            desk.live_readiness={'state':'locked','reason':LOCKED,'error':'Read-only preflight unavailable'}
        await asyncio.sleep(60)


def edge_app(desk,token,kind='both',online=True,news_url='http://host.docker.internal:8099/feed.xml'):
    app=make_app(token,desk,online=online,page=Path(__file__).resolve().parents[1]/'static'/'edge.html')
    async def preflight_worker(app):
        task=asyncio.create_task(readiness_worker(desk,kind,news_url))
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
    if online:
        app.cleanup_ctx.append(preflight_worker)
    return app


def main():
    p=argparse.ArgumentParser(description=BRAND)
    p.add_argument('--mode',choices=('paper','both','live'),default='both')
    p.add_argument('--data-dir',required=True)
    p.add_argument('--port',type=int,default=8093)
    p.add_argument('--container',action='store_true',help='Bind inside isolated Docker container')
    args=p.parse_args()
    if args.mode=='live':
        p.error(LOCKED)
    token=os.environ.get('EDGE_TOKEN','')
    if len(token)<32 or not token.isascii():
        p.error('EDGE_TOKEN must be an independently generated ASCII token, at least 32 chars')
    if args.port in (8091,8092):
        p.error('Production and V2 ports are reserved')
    path,lock=open_instance(args.data_dir)
    try:
        desk=EdgePaper(path)
        web.run_app(edge_app(desk,token,args.mode,news_url=os.getenv('EDGE_NEWS_URL','http://host.docker.internal:8099/feed.xml')),
                    host='0.0.0.0' if args.container else '127.0.0.1',port=args.port)
    finally:
        lock.close()


if __name__=='__main__':
    main()
