"""Serve the isolated paper process through the existing dashboard origin."""
import asyncio
import hmac
import logging
import os
from pathlib import Path
import secrets
import sys

from aiohttp import ClientError, ClientSession, ClientTimeout, web

PAGE = Path(__file__).resolve().parents[1] / 'static' / 'v2.html'


async def supervise(directory, secret):
    while True:
        proc = None
        try:
            # Pass no parent environment, wallet settings or dashboard credentials.
            kwargs = {}
            if os.geteuid() == 0:
                os.chown(directory, 10001, 10001)
                kwargs.update(user=10001, group=10001, extra_groups=[])
            proc = await asyncio.create_subprocess_exec(
                sys.executable, '-m', 'bot.v2', env={
                    'HOST': '127.0.0.1', 'PORT': '8092', 'DATA_DIR': str(directory),
                    'V2_TOKEN': secret, 'PYTHONDONTWRITEBYTECODE': '1',
                }, **kwargs)
            await proc.wait()
            logging.error('Paper service exited with code %s', proc.returncode)
        except OSError:
            logging.exception('Unable to start paper service')
        finally:
            if proc and proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), 4)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
        await asyncio.sleep(30)


def install(app, directory, admin, supervisor=supervise):
    secret = secrets.token_hex(32)

    async def lifecycle(application):
        nonlocal client
        async with ClientSession(timeout=ClientTimeout(total=5)) as client:
            task = asyncio.create_task(supervisor(directory, secret))
            try:
                yield
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    client = None

    async def redirect(req):
        raise web.HTTPPermanentRedirect(location='/v2/')

    async def dashboard(req):
        html = PAGE.read_text().replace('V2 access token from your server', 'existing V1 dashboard login').replace(
            'V2 access token', 'Dashboard password or token')
        return web.Response(text=html, content_type='text/html',
                            headers={'Cache-Control': 'no-store', 'X-Frame-Options': 'DENY'})

    async def forward(req):
        if req.path != '/v2/healthz':
            if not admin or not hmac.compare_digest(
                    req.headers.get('X-V2-Token', '').encode(), admin.encode()):
                raise web.HTTPUnauthorized()
        try:
            async with client.request(req.method, 'http://127.0.0.1:8092' + req.path[3:],
                                      headers={'X-V2-Token': secret}, allow_redirects=False) as response:
                return web.Response(status=response.status, body=await response.read(),
                                    content_type=response.content_type, headers={'Cache-Control': 'no-store'})
        except (ClientError, asyncio.TimeoutError):
            raise web.HTTPServiceUnavailable(text='Paper service unavailable')

    app.cleanup_ctx.append(lifecycle)
    app.router.add_get('/v2', redirect)
    app.router.add_get('/v2/', dashboard)
    app.router.add_get('/v2/healthz', forward)
    app.router.add_get('/v2/api/state', forward)
    for action in ('pause', 'resume', 'flatten'):
        app.router.add_post('/v2/api/' + action, forward)
