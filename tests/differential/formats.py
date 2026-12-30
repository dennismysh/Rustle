"""Random queries in every output format: CSV, Parquet and the table have to hold what the JSON does, and the fields have
to stand in the order of the query's type. Python's own CSV reader and pyarrow read them back.

SHOW=n prints that many differences. usage: formats.py [queries] [first seed]"""
import re, tempfile, time
import pyarrow.parquet as pq
from common import *
from random_queries import program

TABLES = {t: re.findall(r'(\w+): *(?!many)\w', re.sub(r'"[^"]*"', '', body)) for t, body in re.findall(r'^table (\w+) \{([^}]*)\}', SHOP, re.M)}


def parse(t):
    """The type of a query as Python data: a dict for a record, a list for a set, and None for a value."""
    words = re.findall(r'\w+|[{}\[\],:?<>]', t)
    def value():
        w = words.pop(0)
        if w in '{[':
            if words[1:2] == [':']:
                out = {}
                while True:
                    name = words.pop(0); words.pop(0); out[name] = value()
                    if words.pop(0) != ',': break
            else: out = [value()]; words.pop(0)
        elif w in TABLES: out = {f: None for f in TABLES[w]}
        else:
            out = None
            if words[:1] == ['<']: del words[:3]
        while words[:1] == ['?']: words.pop(0)
        return out
    return value()


def ordered(x, t):
    """Whether the fields of a row stand as in its type."""
    if x is None or t is None: return True
    if isinstance(t, list): return all(ordered(y, t[0]) for y in x)
    return list(x) == list(t) and all(ordered(x[k], t[k]) for k in t)


def plain(x):
    """A value by its worth, however it's written."""
    if isinstance(x, dict): return [(k, plain(v)) for k, v in x.items()]
    if isinstance(x, list): return [plain(y) for y in x]
    if isinstance(x, (dt.date, dt.datetime)): return x.isoformat()
    return D(x) if isinstance(x, (int, D)) and not isinstance(x, bool) else x


def text(x):
    if isinstance(x, bool): return 'true' if x else 'false'
    if isinstance(x, (int, D)): return f'{x:f}'.rstrip('0').rstrip('.') if '.' in f'{x:f}' else f'{x:f}'
    return x


def heads(t, at=''):
    if isinstance(t, list): t = t[0]
    if t is None: return [at]
    return [h for k, v in t.items() for h in heads(v, f'{at}.{k}' if at else k)]


def spread(x, t):
    """The cells of a row without sets, for CSV."""
    if t is None: return ['' if x is None else text(x)]
    return [c for k, v in t.items() for c in spread(None if x is None else x[k], v)]


def grid(x, t):
    """The lines a value takes in a table."""
    if x is None: return [['none'] + [''] * (len(heads(t)) - 1)]
    if t is None: return [[f'"{x}"' if x in ('', 'none') else text(x)]]
    if isinstance(t, list): return [l for y in x for l in grid(y, t[0])]
    parts = [(grid(x[k], v), len(heads(v))) for k, v in t.items()]
    return [[c for g, n in parts for c in (g[i] if i < len(g) else [''] * n)] for i in range(max([1] + [len(g) for g, _ in parts]))]


def read_table(s):
    lines = s.split('\n')
    at = [(m.start(), m.end()) for m in re.finditer('─+', lines[1])]
    cells = lambda l: [l[a:b].strip() for a, b in at]
    return cells(lines[0]), [cells(l) for l in lines[2:-3] if not l.startswith('─')], lines[-2]


if __name__ == '__main__':
    n, base, t0 = int(sys.argv[1]) if len(sys.argv) > 1 else 300, int(sys.argv[2]) if len(sys.argv) > 2 else 0, time.time()
    tally, bad = collections.Counter(), []
    with tempfile.TemporaryDirectory() as tmp:
        for s in range(25): write(f'{tmp}/{s}', shop(s))
        qs = [(program(seed), seed % 25) for seed in range(base, base + n)]
        job = lambda i, **k: dict(src=SHOP + qs[i][0], data=f'{tmp}/{qs[i][1]}', params={}, threads=1, **k)
        ways = [{}, dict(format='csv'), dict(format='table'), dict(format='parquet')]
        rs = iter(rust([job(i, **w, **(dict(out=f'{tmp}/{i}.parquet') if w.get('format') == 'parquet' else {})) for i in range(n) for w in ways]))
        for i, (q, _) in enumerate(qs):
            js, cs, tb, pa = [next(rs) for _ in ways]
            if 'error' in js:
                tally['no answer'] += 1
                if not all('error' in x for x in (cs, tb, pa)): bad.append((q, 'only JSON fails', js['error']))
                continue
            def check(what, got, want):
                tally[what] += 1
                # The rows of a set come in any order.
                if got != want and tb['rows'][0]['type'].startswith('{ {') and isinstance(got, (list, tuple)):
                    rows = lambda x: sorted(map(str, x[1] if isinstance(x, tuple) else x))
                    if rows(got) == rows(want): tally['in another order'] += 1; return
                if got != want: bad.append((q, what, str(got)[:700], str(want)[:700]))
            if 'error' in tb or 'error' in pa: bad.append((q, tb.get('error'), pa.get('error'))); continue
            rows, t = js['rows'], parse(tb['rows'][0]['type'])
            if isinstance(t, list): t = t[0]
            if t is None or tb['rows'][0]['type'].endswith('?'): t = dict(value=t)
            if not all(ordered(x, t) for x in rows): bad.append((q, 'fields out of order', tb['rows'][0]['type'], rows[0])); continue
            tally['in the order of the type'] += 1
            tally['with rows'] += bool(rows)
            if 'error' in cs:
                check('no CSV, for a set', 'CSV has no place' in cs['error'] and any('[' in str(v) for v in t.values()), True)
            else:
                check('CSV', list(csv.reader(cs['rows'][0]['text'].splitlines())), [heads(t)] + [spread(x, t) for x in rows])
            check('Parquet', [plain(x) for x in pq.read_table(f'{tmp}/{i}.parquet').to_pylist()], [plain(x) for x in rows])
            check('Parquet columns', pq.read_schema(f'{tmp}/{i}.parquet').names, list(t))
            check('table', read_table(tb['rows'][0]['text']), (heads(t), [l for x in rows for l in grid(x, t)], f'{len(rows)} row' + 's' * (len(rows) != 1)))
    for b in bad[:int(os.environ.get('SHOW', 3))]: print('WRONG', *b, sep='\n  ', end='\n\n')
    print(f'{n} queries: {dict(tally)}, {len(bad)} wrong, {time.time() - t0:.0f} s')
    sys.exit(bool(bad))
