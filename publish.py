"""Build the static site from the public template and the last deployed snapshot."""
import base64
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import timedelta
import gzip
import hashlib
import json
from pathlib import Path
import sys
import time
from urllib.request import Request, urlopen

import pse
import home_prices
import curtailment
import outlook
import weather_sites
from tools import units, weather

SITE = 'https://staihub1.github.io/50herz_pl/'
FILES = dict(snap=pse.CACHE, homePrices=home_prices.CACHE, curtail=curtailment.CACHE,
             outlook=outlook.CACHE, siteWeather=weather_sites.CACHE, units=units.OUTPUT, weather=weather.OUTPUT)
STAMP = {k: 'fetchedAt' if k in ('snap', 'units', 'weather') else 'asOf' for k in FILES}
PREFIX = '<script>window.GRID_PACK='
END = ';</script>'


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()


def unpack(page):
    return json.loads(page.split(PREFIX, 1)[1].split(END, 1)[0])


def previous():
    # Only use the published file as data. All executable assets come from checkout.
    request = Request(SITE + '?pipeline=' + str(time.time_ns()), headers={
        'Accept-Encoding': 'gzip', 'User-Agent': 'Greenville-PL/1', 'Cache-Control': 'no-cache'})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=30) as reply:
                if reply.geturl().split('?')[0] != SITE:
                    raise ValueError('Unexpected host or redirect')
                body = reply.read(32_000_000)
                if reply.headers.get('Content-Encoding') == 'gzip':
                    body = gzip.decompress(body)
                return unpack(body.decode('utf-8'))
        except Exception:
            if attempt == 2:
                raise
            time.sleep(3)


def stamp(obj, key):
    return pse.parse(obj[STAMP[key]])


def save_inputs(data):
    for key, path in FILES.items():
        pse.save(data[key], path)
    if not (pse.load()['history'] and home_prices.load() and outlook.load()
            and weather_sites.load() and curtailment.load()):
        raise ValueError('Unusable input data')


def update_snap():
    snap = pse.load()
    hist = snap['sources']['history']
    ts = hist.get('updatedAt')
    if not ts or outlook.floor(pse.now()) > outlook.floor(pse.parse(ts)) or hist['state'] == 'error':
        pse.refresh_history(snap)
    return snap


def checked(key, new, old):
    if not new or stamp(new, key) < stamp(old, key) or stamp(new, key) > pse.now() + timedelta(minutes=5):
        raise ValueError('Timestamp regression')
    if key == 'snap':
        if (new['live']['ts'] < old['live']['ts'] or not new['history']
                or new['history'][-1]['ts'] < old['history'][-1]['ts']
                or len(new['history']) < len(old['history']) * .9
                or len(new['live']['flows']) != 6):
            raise ValueError('Incomplete PSE data')
    elif key == 'units':
        if new['ts'][-1] < old['ts'][-1] or not new['plants']:
            raise ValueError('Invalid unit history')
    elif key == 'outlook':
        if len(new['rows']) != 672 or new['rows'][0]['ts'] < old['rows'][0]['ts']:
            raise ValueError('Forecast lost coverage')
        if not any(r['weather'] for r in new['rows']):
            prior = {r['ts']: r['weather'] for r in old['rows']}
            for r in new['rows']:
                r['weather'] = prior.get(r['ts'])
            item = next(s for s in new['sources'] if s['id'] == 'weather')
            item['asOf'] = next(s for s in old['sources'] if s['id'] == 'weather').get('asOf')
            item['status'] = 'error'
            new['status'] = 'partial'
    elif key == 'homePrices' and not new['rows']:
        raise ValueError('Missing prices')
    elif key == 'curtail' and not new['days']:
        raise ValueError('Missing days')
    elif key == 'siteWeather' and not new['points']:
        raise ValueError('Missing points')
    elif key == 'weather' and not new['hours']:
        raise ValueError('Missing wind hours')
    encode(new)
    return new


def cache_weather(data):
    """The local server reuses the 9-day hourly forecast across 15-minute releases.
    Preserve the full coverage and the original retrieval time across ephemeral jobs.
    """
    prior = data.get('weatherContext') or {}
    old = prior.get('hours') or {}
    received = prior.get('asOf')
    window = int(pse.now().timestamp()) // 10800
    valid = received and old and int(pse.parse(received).timestamp()) // 10800 == window
    if not valid:
        try:
            values, ts = outlook.weather_for(window)
            if len(values) < 169:
                raise ValueError('Incomplete hourly forecast')
            prior = data['weatherContext'] = dict(asOf=ts, hours={pse.iso(k): v for k,v in values.items()})
            print('ECMWF hourly', len(values), ts)
        except Exception as err:
            print('::warning::Weather provider unavailable', type(err).__name__, getattr(err,'code',''))
    def saved_weather(_window):
        if not prior.get('hours') or not prior.get('asOf'):
            raise ValueError('No previous hourly file')
        if pse.now() - pse.parse(prior['asOf']) > timedelta(hours=6):
            raise ValueError('Using timestamped fallback only')
        return {pse.parse(k): v for k,v in prior['hours'].items()}, prior['asOf']
    outlook.weather_for = saved_weather


def collect(data):
    save_inputs(data)
    cache_weather(data)
    last = data['snap']
    def due(key):
        return outlook.floor(pse.now()) > outlook.floor(stamp(data[key], key))
    recover_weather = (data.get('weatherContext') and
                       any(s['id']=='weather' and s['status']=='error' for s in data['outlook']['sources']))
    jobs = dict(snap=update_snap, units=lambda: units.update(force=due('units')),
                homePrices=lambda: home_prices.update(force=due('homePrices')),
                outlook=lambda: outlook.update(force=bool(recover_weather)),
                weather=weather.update, siteWeather=weather_sites.update)
    if pse.now() - stamp(data['curtail'], 'curtail') >= curtailment.TTL:
        jobs['curtail'] = curtailment.update
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {k: pool.submit(fn) for k, fn in jobs.items()}
        for k, f in futures.items():
            try:
                data[k] = checked(k, f.result(), data[k])
            except Exception as e:
                print('::warning::Retaining ' + k + ' (' + type(e).__name__ + ')')
    snap = deepcopy(data['snap'])
    try:
        pse.refresh_live(snap)
        data['snap'] = checked('snap', snap, last)
    except Exception as e:
        print('::warning::Retaining PSE widget (' + type(e).__name__ + ')')
    snap = data['snap']
    for k in FILES:
        print(k, data[k][STAMP[k]], flush=True)
    print('PSE', snap['live']['ts'], len(snap['history']), snap['history'][-1]['ts'],
          {k: v['state'] for k, v in snap['sources'].items()}, flush=True)
    print('Forecast', data['outlook']['status'], data['outlook']['officialCounts'])
    print('Weather slots',sum(bool(r.get('weather')) for r in data['outlook']['rows']))
    if not any(s.get('status')=='ok' and s['id']=='weather' for s in data['outlook']['sources']):
        print('::warning::Weather context is cached or incomplete')
    if snap['sources']['live']['state'] != 'ok':
        print('::warning::No recent live measurement')
    if snap['sources']['history']['state'] == 'error':
        print('::warning::History unavailable')


def digest(content):
    return hashlib.sha256(content).hexdigest()


def csp(js):
    return 'sha256-' + base64.b64encode(hashlib.sha256(js.encode()).digest()).decode()


def write_site(template, data, dest):
    dest.mkdir(exist_ok=True)
    (dest / 'data').mkdir(exist_ok=True)
    manifest = dict(version=1, published=pse.iso(pse.now()), files={})
    for key in FILES:
        # Keep the large archive stable while the widget changes.
        obj = data[key]
        if key == 'snap':
            manifest['reading'] = dict(live=obj['live'], source=obj['sources']['live'], fetchedAt=obj['fetchedAt'])
            obj = dict(history=obj['history'], market=obj['market'],
                       sources={k: v for k, v in obj['sources'].items() if k != 'live'})
        payload = encode(obj)
        (dest / 'data' / (key + '.json')).write_bytes(payload)
        manifest['files'][key] = digest(payload)
    (dest / 'latest.json').write_bytes(encode(manifest))
    data['cloud'] = dict(files=manifest['files'], published=manifest['published'])
    head, rest = template.split(PREFIX, 1)
    original, tail = rest.split(END, 1)
    js = encode(data).decode().replace('<', r'\u003c').replace('>', r'\u003e').replace('&', r'\u0026')
    hash_old = csp('window.GRID_PACK=' + original + ';')
    hash_new = csp('window.GRID_PACK=' + js + ';')
    if head.count(hash_old) != 1:
        raise ValueError('Cannot verify the original data script')
    page = head.replace(hash_old, hash_new) + PREFIX + js + END + tail
    if '/Users/' in page or 'PRIVATE KEY' in page:
        raise ValueError('Unexpected private content')
    (dest / 'index.html').write_bytes(page.encode())
    (dest / '.nojekyll').touch()
    print('Published data', manifest['published'], digest(page.encode()))


def main():
    template = Path('index.html').read_text()
    bundle = unpack(template)
    seed_time = pse.parse(bundle['cloud']['published'])
    if '--initial' not in sys.argv:
        prior = previous()
        if prior.get('weatherContext', {}).get('asOf','') > bundle.get('weatherContext', {}).get('asOf',''):
            bundle['weatherContext'] = prior['weatherContext']
        for key in FILES:
            if stamp(prior[key], key) >= stamp(bundle[key], key):
                bundle[key] = prior[key]
    collect(bundle)
    write_site(template, bundle, Path('dist'))
    # A weekly recovery page limits data loss if the live deployment becomes unavailable.
    good = (bundle['snap']['sources']['live']['state'] == 'ok'
            and pse.now() - stamp(bundle['outlook'], 'outlook') < timedelta(hours=2))
    if good and pse.now() - seed_time >= timedelta(days=7):
        print('New recovery page ready')
        Path('checkpoint.sha256').write_text(digest(Path('dist/index.html').read_bytes()))


if __name__ == '__main__':
    main()
