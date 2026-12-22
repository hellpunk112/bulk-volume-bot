"""Install a separate V2 service and add its route to an existing Caddy site."""
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import time
import urllib.request

DOMAIN = 'volume.hellpunk.duckdns.org'
ROOT = Path(__file__).resolve().parent


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def find_proxy():
    matches = []
    for cid in command('docker', 'ps', '-q').split():
        info = json.loads(command('docker', 'inspect', '--format', '{{json .Mounts}}', cid))
        for mount in info:
            dest = mount['Destination']
            if dest in ('/etc/caddy', '/etc/caddy/Caddyfile'):
                file = Path(mount['Source'])
                if file.is_dir():
                    file = file / 'Caddyfile'
                if file.is_file() and DOMAIN in file.read_text():
                    matches.append((file.resolve(), cid))
    file = Path('/etc/caddy/Caddyfile')
    if not matches and file.exists() and DOMAIN in file.read_text():
        matches.append((file.resolve(), None))
    if len(matches) != 1:
        raise SystemExit('Cannot uniquely identify the Caddy site. See V2.md for manual routing.')
    return matches[0]


def add_route(config, upstream):
    if re.search(r'/v2(?:/|\s|\*)', config):
        raise ValueError('A /v2 route already exists. No Caddy changes made.')
    site = re.compile(r'(?m)^(?:https://)?' + re.escape(DOMAIN) + r'[ \t]*\{[ \t]*$')
    if len(site.findall(config)) != 1:
        raise ValueError('Expected one literal site block. See V2.md for manual routing.')
    return site.sub(lambda match: match[0] + '''
    # BULK Volume V2
    redir /v2 /v2/ 308
    handle_path /v2/* {
        reverse_proxy ''' + upstream + '''
    }''', config)


def page(url):
    with urllib.request.urlopen(url, timeout=12) as response:
        return response.read()


def main():
    os.chdir(ROOT)
    if os.geteuid() or ROOT == Path('/opt/bulk-volume-bot'):
        raise SystemExit('Run as root from a dedicated V2 checkout.')
    os.umask(0o077)
    file, cid = find_proxy()
    prefix = ['docker', 'exec', cid] if cid else []
    def caddy(action):
        command(*prefix, 'caddy', action, '--config', '/etc/caddy/Caddyfile', '--adapter', 'caddyfile')

    original = file.read_text()
    upstream = '127.0.0.1:8092'
    compose = ['docker', 'compose', '--env-file', '.v2.env', '-p', 'bulk-volume-v2', '-f', 'compose.v2.yaml']
    if cid:
        networks = json.loads(command('docker', 'inspect', '--format', '{{json .NetworkSettings.Networks}}', cid))
        if 'host' not in networks:
            network = 'bulk-copytrader_default'
            if network not in networks:
                raise SystemExit('Caddy uses a different Docker network. See V2.md.')
            upstream = 'volume-v2:8092'
            compose.extend(['-f', 'proxy.v2.yaml'])
    replacement = add_route(original, upstream)
    caddy('validate')
    url = 'https://' + DOMAIN
    page(url + '/')
    env = Path('.v2.env')
    if not env.exists():
        with env.open('x') as handle:
            handle.write('V2_TOKEN=' + secrets.token_hex(32) + '\n')
    os.environ.pop('V2_TOKEN', None)
    subprocess.run([*compose, 'up', '-d', '--build', '--wait'], check=True)
    if json.loads(page('http://127.0.0.1:8092/healthz')).get('version') != 2:
        raise RuntimeError("Unexpected local V2 response")
    backup = file.with_name(file.name + '.before-v2-' + str(time.time_ns()))
    if file.read_text() != original:
        raise SystemExit('Caddyfile changed during build. Refusing to overwrite.')
    shutil.copy2(file, backup)
    print('Caddy backup', backup)
    try:
        # In-place writes preserve Docker single-file bind mounts.
        file.write_text(replacement)
        caddy('validate')
        caddy('reload')
        if json.loads(page(url + '/v2/healthz')).get('version') != 2 or b'Volume V2' not in page(url + '/v2/'):
            raise RuntimeError('Unexpected public V2 response')
        page(url + '/')
    except BaseException:
        file.write_text(original)
        caddy('reload')
        raise
    print('Verified', url + '/v2/')
    print('View the dashboard token privately on this VPS with: cut -d= -f2 .v2.env')


if __name__ == '__main__':
    main()
