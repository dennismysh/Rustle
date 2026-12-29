"""The spec's test queries on random shops: the Rust build against the simulator and against SQLite.

usage: spec_queries.py [shops]"""
import re, sqlite3, tempfile, time
from braces import braces
from common import *

read = lambda n, ext: open(os.path.join(ROOT, f'tests/queries/{n:02}.{ext}')).read()


def sqlite(data):
    c = sqlite3.connect(':memory:')
    for t, rows in data.items():
        cols = COLUMNS[t].split()
        c.execute(f'create table {t}({",".join(chr(34) + x + chr(34) for x in cols)})')
        plain = lambda q: int(q * 100) if isinstance(q, D) else q.isoformat() if isinstance(q, dt.date) else q
        c.executemany(f'insert into {t} values({",".join("?" * len(cols))})', [[plain(x[k]) for k in cols] for x in rows])
    return c


# Division and averages, which SQLite computes in floating point, so the two only have to agree closely.
CLOSE = [
    ('orders | select { id, x: items | avg(qty * price), y: (items | sum(price)) / (this.payments | count) }',
     """select id, (select avg(qty * price) / 100.0 from order_items where "order" = o.id),
        (select coalesce(sum(price), 0) / 100.0 from order_items where "order" = o.id) / (select count(*) from payments where "order" = o.id)
        from orders o"""),
    ('order_items | group product.category as c | select { c, x: rows | avg(price), y: (rows | count) / (rows | sum(qty)) }',
     """select category, avg(price) / 100.0, count(*) * 1.0 / sum(qty) from order_items join products on sku = product group by 1"""),
]


def close(a, b):
    return a == b or None not in (a, b) and not isinstance(a, str) and abs(float(a) - float(b)) <= 1e-9 * max(1, abs(float(b)))


def cells(v):
    """One result row as SQL would print it, with money in cents and nested rows spread out."""
    rows = [()]
    for _, x in v:
        if isinstance(x, list):
            rows = [a + b for a in rows for y in x for b in cells(y)] or [rows[0] + (None,) * 3]
        elif isinstance(x, tuple):
            rows = [a + b for a in rows for b in cells(x)]
        else:
            x = int(x * 100) if isinstance(x, D) else x.isoformat() if isinstance(x, dt.date) else x
            rows = [a + (x,) for a in rows]
    return rows


# Column order of each SQL twin; `None` compares the ID alone.
ORDER = {6: ['id', 'items'], 10: ['id', 'line', 'name'], 13: ['status', 'n'], 16: ['id', 'name', 'spent'], 20: ['category', 'top'],
         21: ['placed', 'sales', 'running'], 22: ['month', 'sales', 'change'], 23: ['month', 'paid', 'shipped', 'cancelled']}


def as_sql(n, value):
    out = []
    for row in value:
        d = dict(row)
        if n == 19:
            out.append((d['id'], d['latest'] and dict(d['latest'])['placed'].isoformat()))
        elif 'email' in d or 'placed' in d and n != 21:
            out.append((d['id'],))
        else:
            out += cells([(k, d[k]) for k in ORDER.get(n, d)])
    return out


if __name__ == '__main__':
    shops, t0 = int(sys.argv[1]) if len(sys.argv) > 1 else 40, time.time()
    progs = {n: sim.Program(SHOP + braces(read(n, 'rustle'))) for n in range(1, 24)}
    bad, count = collections.Counter(), 0
    with tempfile.TemporaryDirectory() as tmp:
        jobs, want = [], []
        for seed in range(shops):
            data = shop(seed)
            write(f'{tmp}/{seed}', data)
            db = sqlite(data)
            for n, p in progs.items():
                jobs.append(dict(src=SHOP + read(n, 'rustle'), data=f'{tmp}/{seed}', params={}))
                want.append((seed, n, p.type, from_sim(p.run(p.load(data)), p.type), db.execute(read(n, 'sql')).fetchall()))
        for r, (seed, n, t, a, s) in zip(rust(jobs), want):
            count += 1
            if 'error' in r:
                bad[n, r['error'][:300]] += 1
                continue
            b = from_json(r['rows'], t, True)
            if a != b:
                if not bad[n, 'differs from the simulator']: print(f'query {n}, shop {seed}\n  simulator {str(a)[:300]}\n  rust      {str(b)[:300]}')
                bad[n, 'differs from the simulator'] += 1
            got = as_sql(n, b)
            if (got != s) if t.k == 'List' else (sorted(got, key=key) != sorted(s, key=key)):
                if not bad[n, 'differs from SQLite']: print(f'query {n}, shop {seed}\n  sqlite {str(s)[:300]}\n  rust   {str(got)[:300]}')
                bad[n, 'differs from SQLite'] += 1
        jobs, want = [], []
        for seed in range(shops):
            db = sqlite(shop(seed))
            for n, (q, sql) in enumerate(CLOSE):
                p = sim.Program(SHOP + q)
                jobs.append(dict(src=SHOP + q, data=f'{tmp}/{seed}', params={}))
                want.append((f'division {n + 1}', p.type, from_sim(p.run(p.load(shop(seed))), p.type), db.execute(sql).fetchall()))
        for r, (n, t, a, s) in zip(rust(jobs), want):
            count += 1
            b = from_json(r['rows'], t, True) if 'rows' in r else r['error']
            rows = sorted(tuple(x for _, x in sorted(row)) for row in b) if 'rows' in r else []
            ok = len(rows) == len(s) and all(all(map(close, x, y)) for x, y in zip(rows, sorted(s)))
            if a != b or not ok:
                print(f'{n}\n  simulator {str(a)[:300]}\n  rust      {str(b)[:300]}\n  sqlite    {str(s)[:300]}')
                bad[n, 'differs'] += 1
    for (n, why), k in sorted(bad.items(), key=str): print(f'query {n}: {k} shops: {why}')
    print(f'{count - sum(bad.values())} of {count} answers match both ({len(progs) + len(CLOSE)} queries, {shops} shops, {time.time() - t0:.0f}s)')
    sys.exit(bool(bad))
