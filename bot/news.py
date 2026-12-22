"""High-impact economic-calendar blackout guard.

Uses the existing VPS news proxy feed (ForexFactory-compatible XML). Times are treated as UTC,
which is how the feed is consumed by the other bots on the VPS.
"""
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import aiohttp


class NewsGuard:
    def __init__(self, url='http://host.docker.internal:8099/feed.xml'):
        self.url = url
        self.events = []
        self.last_fetch = 0
        self.last_error = None

    async def update(self, force=False):
        if not force and time.time() - self.last_fetch < 900:
            return
        self.last_fetch = time.time()
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(self.url, timeout=12) as r:
                    raw = await r.read()
            root = ET.fromstring(raw)
            events = []
            for ev in root.findall('.//event'):
                def txt(name):
                    x = ev.find(name)
                    return (x.text or '').strip() if x is not None and x.text else ''
                impact = txt('impact').lower()
                date = txt('date')
                timestr = txt('time').lower().replace(' ', '')
                if not impact or not date or not timestr or 'day' in timestr or 'tentative' in timestr:
                    continue
                try:
                    dt = datetime.strptime(date + ' ' + timestr, '%m-%d-%Y %I:%M%p').replace(tzinfo=timezone.utc)
                except Exception:
                    continue
                events.append({'title': txt('title'), 'country': txt('country'), 'impact': impact, 'time': int(dt.timestamp() * 1000)})
            self.events = events
            self.last_error = None
        except Exception as e:
            self.last_error = str(e)

    def blocked(self, before_min=20, after_min=10, usd_only=True):
        now = int(time.time() * 1000)
        before = int(float(before_min) * 60000)
        after = int(float(after_min) * 60000)
        for e in self.events:
            if e.get('impact') != 'high':
                continue
            if usd_only and e.get('country') != 'USD':
                continue
            if int(e['time']) - before <= now <= int(e['time']) + after:
                return e
        return None

    def status(self):
        return {'events': len(self.events), 'lastFetch': int(self.last_fetch * 1000) if self.last_fetch else 0, 'lastError': self.last_error}
