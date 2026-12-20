#!/usr/bin/env python3
"""Absorb plain http/socks5 proxy lists (idea borrowed from
yuripu1997/proxy-pool) into the aggregator pipeline.

Fetches public ip:port lists from fixed URLs (raw.githubusercontent.com +
api.proxyscrape.com), converts them to Clash proxies, geo-locates fresh IPs
via ip-api.com batch (cached forever in plain_geo.json), keeps focus
countries only, tags each node with its source (plain_meta.json) so the
local tester's verdicts can be attributed per source, and writes:
  plain-pool.yaml    - the plain nodes (focus countries)
  pool-combined.yaml - gist pool + plain nodes (gist wins key collisions)
Pure file/API processing. NEVER connects to any proxy node.
Always exits 0: on any failure the combined pool falls back to gist-only.
"""
import os, re, sys, json, time, random, ipaddress, urllib.request, yaml

BASE = '.'
UA = {'User-Agent': 'daye-plainpool/1.0'}

# (source, url, clash type, sample cap or None) in yield-priority order:
# per proxy-pool's measured yields, small fresh sources beat big stale ones.
SOURCES = [
    ('proxyscrape_s5', 'https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5&proxy_format=protocolipport&format=text', 'socks5', None),
    ('monosans5', 'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt', 'socks5', None),
    ('hideip', 'https://raw.githubusercontent.com/zloi-user/hideip.me/main/http.txt', 'http', None),
    ('proxyscrape_http', 'https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http&proxy_format=protocolipport&format=text', 'http', None),
    ('monosans', 'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt', 'http', None),
    ('vakhov', 'https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt', 'http', None),
    ('roosterkid', 'https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt', 'http', None),
    ('proxifly_s5', 'https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/socks5/data.txt', 'socks5', 800),
    ('speedx5', 'https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt', 'socks5', 800),
    ('proxifly_http', 'https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/http/data.txt', 'http', 800),
    ('speedx', 'https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt', 'http', 800),
]
CC2CN = {'HK': '香港', 'TW': '台湾', 'KR': '韩国', 'JP': '日本', 'SG': '新加坡',
         'US': '美国', 'AU': '澳大利亚', 'DE': '德国', 'FR': '法国', 'GB': '英国'}
GEO_CAP = 2500  # max fresh ip-api lookups per run (cache makes later runs cheap)
LINE_RE = re.compile(r'(?:(?:https?|socks[45])://)?(\d{1,3}(?:\.\d{1,3}){3}):(\d{2,5})')

class Loader(yaml.SafeLoader):
    pass
Loader.add_multi_constructor('!', lambda l, s, n: l.construct_scalar(n) if isinstance(n, yaml.ScalarNode) else None)

def load_yaml_proxies(path):
    if not os.path.exists(path):
        return []
    raw = re.sub(r'!<[^>]+>\s*', '', open(path, encoding='utf-8').read())
    return yaml.load(raw, Loader=Loader).get('proxies', []) or []

def load_json(name, default):
    p = os.path.join(BASE, name)
    return json.load(open(p)) if os.path.exists(p) else default

def fetch(url, timeout=30):
    last = None
    for attempt, t in enumerate((timeout, 60)):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=t) as r:
                return r.read().decode('utf-8', 'replace')
        except Exception as e:
            last = e
            if attempt == 0:
                time.sleep(3)
    raise last

def geo_batch(ips):
    """ip-api.com batch lookup: {ip: {cc, hosting}}; failures -> {} entries."""
    out = {}
    for i in range(0, len(ips), 100):
        chunk = ips[i:i + 100]
        try:
            body = json.dumps(chunk).encode()
            req = urllib.request.Request(
                'http://ip-api.com/batch?fields=status,countryCode,hosting',
                data=body, headers={**UA, 'Content-Type': 'application/json'})
            with urllib.request.urlopen(req, timeout=30) as r:
                arr = json.loads(r.read().decode('utf-8'))
            for ip, item in zip(chunk, arr):
                if isinstance(item, dict) and item.get('status') == 'success':
                    out[ip] = {'cc': item.get('countryCode', ''), 'hosting': bool(item.get('hosting'))}
        except Exception as e:
            print(f'plainpool: geo batch failed ({e})')
        time.sleep(1.2)
    return out

def main():
    gist = load_yaml_proxies(os.path.join(BASE, 'gist-latest.yaml'))
    gist_keys = {f"{p.get('server')}:{p.get('port')}" for p in gist}
    bad = set(load_json('verified_bad.json', []))
    geo_cache = load_json('plain_geo.json', {})
    meta = load_json('plain_meta.json', {})

    # 1) fetch + parse all sources (priority order; first source wins a key)
    found = {}   # key -> (src, type, ip, port)
    per_src = {}
    for src, url, ptype, cap in SOURCES:
        try:
            text = fetch(url)
        except Exception as e:
            print(f'plainpool: source {src} fetch failed ({e})')
            per_src[src] = (0, 0)
            continue
        pairs = []
        for m in LINE_RE.finditer(text):
            ip, port = m.group(1), int(m.group(2))
            try:
                addr = ipaddress.ip_address(ip)
            except ValueError:
                continue
            if not addr.is_global or not (1 <= port <= 65535):
                continue
            pairs.append((ip, port))
        pairs = list(dict.fromkeys(pairs))
        if cap and len(pairs) > cap:
            random.Random(20261125).shuffle(pairs)
            pairs = pairs[:cap]
        kept = 0
        for ip, port in pairs:
            key = f'{ip}:{port}'
            if key in found or key in gist_keys or key in bad:
                continue
            found[key] = (src, ptype, ip, port)
            kept += 1
        per_src[src] = (len(pairs), kept)

    # 2) geo-locate fresh IPs (cached across runs)
    fresh_ips = sorted({ip for _, _, ip, _ in found.values() if ip not in geo_cache})
    if len(fresh_ips) > GEO_CAP:
        print(f'plainpool: {len(fresh_ips)} fresh IPs, geo-capped at {GEO_CAP} this run')
        fresh_ips = fresh_ips[:GEO_CAP]
    if fresh_ips:
        geo_cache.update(geo_batch(fresh_ips))
        json.dump(geo_cache, open(os.path.join(BASE, 'plain_geo.json'), 'w'))

    # 3) build plain proxies for focus countries
    plain, seq = [], {}
    for key, (src, ptype, ip, port) in found.items():
        g = geo_cache.get(ip)
        if not g:
            continue
        cn = CC2CN.get(g.get('cc', ''))
        if not cn:
            continue
        res = not g.get('hosting', True)
        seq[cn] = seq.get(cn, 0) + 1
        name = f"{cn} {'家宽 ' if res else ''}pp{seq[cn]:03d}"
        plain.append({'name': name, 'type': ptype, 'server': ip, 'port': port})
        meta.setdefault(key, {'src': src, 'cc': g['cc']})
    json.dump(meta, open(os.path.join(BASE, 'plain_meta.json'), 'w'), ensure_ascii=False)

    with open(os.path.join(BASE, 'plain-pool.yaml'), 'w', encoding='utf-8') as f:
        yaml.dump({'proxies': plain}, f, allow_unicode=True, sort_keys=False, width=4096)
    combined = gist + plain
    with open(os.path.join(BASE, 'pool-combined.yaml'), 'w', encoding='utf-8') as f:
        yaml.dump({'proxies': combined}, f, allow_unicode=True, sort_keys=False, width=4096)

    kept_src = {}
    for p in plain:
        s = meta[f"{p['server']}:{p['port']}"]['src']
        kept_src[s] = kept_src.get(s, 0) + 1
    parts = ' '.join(f"{s}:{kept_src.get(s, 0)}" for s, *_ in SOURCES if kept_src.get(s))
    print(f'plainpool: {len(plain)} plain nodes merged (pool {len(gist)} -> {len(combined)}); by source: {parts}')

if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        print(f'plainpool: FAILED ({e}); combined pool falls back to gist-only')
        try:
            gist = load_yaml_proxies(os.path.join(BASE, 'gist-latest.yaml'))
            with open(os.path.join(BASE, 'pool-combined.yaml'), 'w', encoding='utf-8') as f:
                yaml.dump({'proxies': gist}, f, allow_unicode=True, sort_keys=False, width=4096)
        except Exception:
            if os.path.exists(os.path.join(BASE, 'pool-combined.yaml')):
                os.remove(os.path.join(BASE, 'pool-combined.yaml'))
    sys.exit(0)
