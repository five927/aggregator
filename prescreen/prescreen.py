#!/usr/bin/env python3
"""Overseas pre-screen: delay-test every pool node from the Actions runner.

Reads pool-combined.yaml (gist pool + plain lists, built by
plainpool_actions.py), renames nodes to pNNNN, runs mihomo with a url-test
group against gstatic generate_204, polls the external controller, and
writes prescreen.json keyed by server:port with delay (0 = dead/timeout)
and country parsed from the original name. The workflow uploads the JSON
into the product gist; the local refresh applies it as a quality gate.
"""
import json, os, re, subprocess, sys, time, urllib.request
from datetime import datetime, timezone
import yaml

COUNTRIES = {'香港', '台湾', '韩国', '日本', '新加坡', '美国',
             '澳大利亚', '德国', '法国', '英国'}
TEST_URL = 'http://www.gstatic.com/generate_204'
CTRL = 'http://127.0.0.1:19090'


class Loader(yaml.SafeLoader):
    pass


Loader.add_multi_constructor(
    '!', lambda l, s, n: l.construct_scalar(n) if isinstance(n, yaml.ScalarNode) else None)


def parse_country(name):
    base = str(name).replace('家宽', '').strip()
    return base.rsplit(' ', 1)[0].strip() if ' ' in base else base


def main():
    raw = open('pool-combined.yaml', encoding='utf-8').read()
    raw = re.sub(r'!<[^>]+>\s*', '', raw)
    proxies = yaml.load(raw, Loader=Loader).get('proxies', []) or []
    entries, meta, seen = [], {}, set()
    for p in proxies:
        key = f"{p.get('server')}:{p.get('port')}"
        country = parse_country(p.get('name', ''))
        if key in seen or country not in COUNTRIES:
            continue
        seen.add(key)
        q = dict(p)
        q.pop('dialer-proxy', None)
        q['name'] = f'p{len(entries):04d}'
        entries.append(q)
        meta[q['name']] = {'key': key, 'c': country}
    print(f'prescreen pool: {len(entries)} nodes', flush=True)
    config = {
        'external-controller': '127.0.0.1:19090',
        'allow-lan': False,
        'mode': 'rule',
        'log-level': 'warning',
        'proxies': entries,
        'proxy-groups': [{
            'name': 'PRESCREEN', 'type': 'url-test', 'url': TEST_URL,
            'interval': 3600, 'lazy': False, 'timeout': 5000,
            'proxies': [e['name'] for e in entries],
        }],
        'rules': ['MATCH,PRESCREEN'],
    }
    with open('prescreen-config.yaml', 'w', encoding='utf-8') as f:
        yaml.dump(config, f, allow_unicode=True, sort_keys=False, width=4096)
    if os.environ.get('PRESCREEN_DRY'):
        print('dry run: config written, not testing')
        return
    proc = subprocess.Popen(['./mihomo', '-f', 'prescreen-config.yaml'],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        deadline = time.time() + 420
        results = {}
        while time.time() < deadline:
            time.sleep(10)
            try:
                with urllib.request.urlopen(CTRL + '/proxies', timeout=10) as r:
                    data = json.load(r)['proxies']
            except Exception:
                continue
            done = 0
            for name, m in meta.items():
                hist = (data.get(name) or {}).get('history') or []
                if hist:
                    done += 1
                    results[m['key']] = {'d': hist[-1].get('delay', 0), 'c': m['c']}
            print(f'tested {done}/{len(meta)}', flush=True)
            if done >= len(meta) * 0.99:
                break
        for name, m in meta.items():
            results.setdefault(m['key'], {'d': 0, 'c': m['c']})
    finally:
        proc.terminate()
    alive = sum(1 for v in results.values() if v['d'] > 0)
    out = {
        'generated_at': datetime.now(timezone.utc).isoformat(),
        'total': len(results), 'alive': alive, 'results': results,
    }
    with open('prescreen.json', 'w', encoding='utf-8') as f:
        json.dump(out, f, ensure_ascii=False)
    by_country = {}
    for v in results.values():
        a = by_country.setdefault(v['c'], [0, 0])
        a[0] += 1
        a[1] += 1 if v['d'] > 0 else 0
    print(f"prescreen done: alive {alive}/{len(results)}")
    for c, (tot, al) in sorted(by_country.items()):
        print(f'  {c}: {al}/{tot}')


if __name__ == '__main__':
    main()
