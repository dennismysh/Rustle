"""Drafts a schema with `rustle init` for random shops and for tables with odd names and values, then reads every table
through its draft and compares each value with what was stored. Takes PARQUET, JSON and DATABASE like the others."""
import csv, datetime as dt, os, random, re, subprocess, sys, tempfile
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal as D
import common
from common import BATCH, COLUMNS, PLACES, rust, shop, write

RUSTLE = os.path.join(os.path.dirname(os.path.dirname(BATCH)), 'rustle')
NAMES = ['id', 'Order No', 'customer_id', 'customerId', 'from', 'key', 'table', 'end', 'Größe', '2nd', 'a.b', 'A', 'a b', 'a_b', 'value', 'Date',
         'rows', 'x-y', '日本', 'select', 'none', 'this', 'parent_id', 'many', 'loose', ' pad ', '%', 'count', 'items', 'true']
VALUES = [['1', '2', '3'], ['007', '12'], ['1.50', '2', '-0.001'], ['1e5', '3'], ['true', 'FALSE'], ['2026-01-31', '1999-12-01'], ['2026-02-30', '2026-01-01'],
          ['2026-01-31T09:30:00Z', '2026-01-31 09:30:00.25'], ['2026-01-31 09:30:00+00'], ['2026-01-31T09:30'], ['9' * 19, '1'], ['9' * 40], ['-', '+1', '.5', '5.'], ['Ann', 'Bo', 'x"y', 'a,b', ' '],
          ['NULL', 'null', 'NaN'], ['0', '-0'], ['é', '日本\n語'], ['Paid', 'Open'], ['1', '1.0'], ['1234567890123456789012345678.1234567890']]


def init(place):
    p = subprocess.run([RUSTLE, 'init', '--data', PLACES.get(place, place)], capture_output=True, text=True)
    return p.stdout, p.stderr


def odd(seed, folder):
    r = random.Random(seed)
    os.makedirs(folder)
    tables = {}
    for t in r.sample(['order list', 'customers', 'Table', 'enum', 'x.y', 'Kunden-Größe', '1st'], 3):
        names, n = r.sample(NAMES, r.randint(1, 7)), r.choice([0, 1, 5, 40])
        cols = [(r.choice(VALUES), r.choice([0, 0, .3])) for _ in names]
        rows = [[str(i) if c == 'id' else '' if r.random() < hole else r.choice(v) for c, (v, hole) in zip(names, cols)] for i in range(n)]
        with open(f'{folder}/{t}.csv', 'w', newline='') as f:
            w = csv.writer(f, quoting=csv.QUOTE_ALL if len(names) == 1 else csv.QUOTE_MINIMAL)
            w.writerow(names), w.writerows(rows)
        tables[t] = names, rows
    return tables


def parse(draft):
    """Each table's stored name, with its fields as (name, stored name, type)."""
    out = {}
    for m in re.finditer(r'^table (\w+) \{\n(.*?)^\}(?: from "([^"]*)")?$', draft, re.S | re.M):
        fields = []
        for line in m[2].splitlines():
            f = re.match(r'  (?:key )?(\w+): (?!many|Auto)((?:loose )?\w+\??)(?: from "(.*?)")?(?:  //.*)?$', line)
            if f and not line.startswith('  //'): fields.append((f[1], f[3] or f[1], f[2]))
        out[m[3] or m[1]] = m[1], fields
    return out


def same(stored, got):
    if type(stored) is dt.date and str(got).endswith('T00:00:00Z'): got = got[:10]
    if stored in ('', None) or got in ('', None): return stored in ('', None) and got in ('', None)
    if isinstance(got, bool): return str(stored).lower() in (str(got).lower(), str(int(got)))
    if isinstance(got, (int, D)): return D(str(stored)) == got
    norm = lambda x: re.sub(r'(\.\d*?)0+$', r'\1', re.sub(r'(Z|\+00)$', '', str(x)).replace(' ', 'T')).rstrip('.')
    norm = lambda x, norm=norm: norm(x) + ':00' if len(norm(x)) == 16 else norm(x)
    return str(stored) == got or got.endswith('Z') and norm(stored) == norm(got)


if __name__ == '__main__':
    n, bad, kinds = int(sys.argv[1]) if len(sys.argv) > 1 else 60, [], {}
    with tempfile.TemporaryDirectory() as tmp:
        places = {}
        for i in range(n):
            data = shop(i % 25)
            write(f'{tmp}/{i}', data)
            places[f'{tmp}/{i}'] = {t: (COLUMNS[t].split(), [[x[c] for c in COLUMNS[t].split()] for x in rows]) for t, rows in data.items()}
        if 'DATABASE' not in os.environ and 'PARQUET' not in os.environ:
            for i in range(n * 5): places[f'{tmp}/o{i}'] = odd(i, f'{tmp}/o{i}')
        with ThreadPoolExecutor(4) as ex: drafts = list(ex.map(init, places))
        # What no row has, these can't know of.
        loose = 'JSON' in os.environ or os.environ.get('DATABASE', '').startswith('mongodb')
        jobs, want = [], []
        for (place, tables), (draft, err) in zip(places.items(), drafts):
            if err: bad.append((place, err)); continue
            found = parse(draft)
            for t, (names, rows) in tables.items():
                got = found.get(t) or found.get(t + '.csv')
                if not rows and loose: continue  # an empty file has no names
                left = [x for x in names if not got or x not in [f[1] for f in got[1]]]
                if loose: left = [x for x in left if any(r[names.index(x)] is not None for r in rows)]
                if left: bad.append((place, f'{t}: no {left}\n{draft}')); continue
                got = got[0], [f for f in got[1] if f[1] in names]
                for f in got[1]: kinds[f[2]] = kinds.get(f[2], 0) + 1
                jobs.append(dict(src=f'{draft}\n{got[0]} | select {{ {", ".join(f"f{i}: this.{f[0]}" for i, f in enumerate(got[1]))} }}', data=place, params={}))
                order = [names.index(f[1]) for f in got[1]]
                want.append((place, t, [[r[i] for i in order] for r in rows]))
        for job, r, (place, t, rows) in zip(jobs, rust(jobs), want):
            if 'error' in r: bad.append((place, f'{t}: {r["error"]}\n{job["src"]}')); continue
            got = [list(x.values()) for x in r['rows']]
            # Selecting drops repeated rows, so this compares the two as sets.
            lost = next((r for r in rows if not any(all(map(same, r, g)) for g in got)), None)
            more = next((g for g in got if not any(all(map(same, r, g)) for r in rows)), None)
            if lost or more: bad.append((place, f'{t}: lost {lost}, made up {more}\n{job["src"]}'))
    for place, why in bad[:4]: print(f'--- {place}\n{why[:1800]}')
    print(f'{len(jobs)} tables read back through {len(places)} drafts, {len(bad)} wrong')
    print('types:', ', '.join(f'{v} {k}' for k, v in sorted(kinds.items(), key=lambda x: -x[1])[:16]))
    sys.exit(bool(bad))
