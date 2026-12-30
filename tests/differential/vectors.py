"""Nearest rows by `near`, against the same worked out here in 64 bits, and against pgvector's own operator.
Usage: vectors.py QUERIES SEED. KIND is csv, list32, list64, fixed, sqlite, or with DATABASE set to a Postgres server
vector, float4[], float8[] or text."""
import math, tempfile, time
from common import *

if __name__ == '__main__':
    n, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    r, to = random.Random(seed), os.environ.get('DATABASE', '')
    kinds = ['vector', 'float4[]', 'float8[]', 'text'] if to else ['csv'] if 'WEB' in os.environ else ['csv', 'list32', 'list64', 'fixed', 'sqlite']
    import numpy as np
    wrong, jobs, want, native = 0, [], [], 0
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(n):
            kind, size, rows = kinds[i % len(kinds)], r.choice([1, 2, 7, 8, 9, 64, 384]), r.randint(1, 60)
            f = np.float32
            # Some vectors point the same way, some are zero, and some are missing.
            make = lambda: np.array([r.gauss(0, 1) for _ in range(size)] if r.random() < .95 else [0.0] * size, dtype=f)
            some = [make() for _ in range(rows)]
            for j in range(rows):
                if r.random() < .1: some[j] = (some[r.randrange(rows)] * 2).astype(f)
            data = [None if r.random() < .1 else v for v in some]
            q, k, folder = make(), r.randint(1, 12), f'{tmp}/v{i}'
            os.makedirs(folder)
            text = lambda v, a='[]': None if v is None else a[0] + ','.join(repr(float(x)) if kind == 'list64' else str(x) for x in v) + a[1]
            group = [r.randint(0, 2) for _ in range(rows)]
            if to:
                a = '{}' if '[' in kind else '[]'
                name, col = f'test_v{i}', f'{kind}({size})' if 'vec' in kind else kind
                vals = ', '.join(f"({j}, {group[j]}, " + ('NULL' if v is None else f"'{text(v, a)}'") + ')' for j, v in enumerate(data))
                sql = f'DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}; CREATE TABLE {name}.docs (id int primary key, g int not null, v {col}); INSERT INTO {name}.docs VALUES {vals};'
                if kind == 'vector': sql += f"SELECT id FROM {name}.docs WHERE v IS NOT NULL AND g > 0 ORDER BY round(coalesce(nullif(v <=> '{text(q)}', 'NaN'), 1)::numeric, 7), id LIMIT {k};"
                out = subprocess.run(['psql', '-qXAt', '-v', 'ON_ERROR_STOP=1', to], input=sql, text=True, check=True, capture_output=True).stdout
                data_at = f'{to}?options=-csearch_path%3D{name}'
            elif kind == 'csv':
                with open(f'{folder}/docs.csv', 'w', newline='') as o: csv.writer(o).writerows([['id', 'g', 'v'], *((j, group[j], text(v)) for j, v in enumerate(data))])
            elif kind == 'sqlite':
                db = sqlite3.connect(f'{folder}/shop.db')
                db.execute('create table docs (id integer primary key, g int not null, v text)')
                db.executemany('insert into docs values (?, ?, ?)', [(j, group[j], text(v)) for j, v in enumerate(data)])
                db.commit(); db.close()
            else:
                import pyarrow as pa, pyarrow.parquet as pq
                t = dict(list32=pa.list_(pa.float32()), list64=pa.list_(pa.float64()), fixed=pa.list_(pa.float32(), size))[kind]
                pq.write_table(pa.table({'id': list(range(rows)), 'g': group, 'v': pa.array([None if v is None else [float(x) for x in v] for v in data], t)}), f'{folder}/docs.parquet', row_group_size=7)
            if not to: data_at = f'{folder}/shop.db' if kind == 'sqlite' else folder
            def far(v):
                v, w = [float(x) for x in v], [float(x) for x in q]
                s = math.sqrt(math.fsum(x * x for x in v) * math.fsum(x * x for x in w))
                return 1 if s == 0 else min(2, max(0, 1 - math.fsum(x * y for x, y in zip(v, w)) / s))
            best = sorted((round(far(v), 7), j) for j, v in enumerate(data) if v is not None and group[j] > 0)[:k]
            want.append((kind, best, [int(x) for x in out.split()] if kind == 'vector' else None))
            jobs.append(dict(src='table docs { key id: Int  g: Int  v: Vector? }\nparam q: Vector\n'
                             f'docs | where g > 0 | flatten v as e | sort near(e, q), id | take {k} | select {{ id, x: near(e, q) }}', data=data_at, params=dict(q=text(q))))
        for (kind, a, theirs), got in zip(want, rust(jobs)):
            b = [(float(x['x']), x['id']) for x in got['rows']] if 'rows' in got else got
            # The last digit may round differently, which can also swap two rows that are that close.
            same = lambda ids, most=3e-7: ids == [i for _, i in b] or len(ids) == len(b) and any(abs(x[0] - y[0]) < most for x, y in zip(b, b[1:]))
            ok = 'rows' in got and len(a) == len(b) and all(abs(x[0] - y[0]) < 3e-7 for x, y in zip(a, b)) and same([i for _, i in a])
            if ok and theirs is not None: ok, native = same(theirs, 3e-6), native + 1  # pgvector adds up in 32 bits
            if not ok:
                wrong += 1
                if wrong < 4: print(kind, '\n ', str(a)[:300], '\n ', str(b)[:300], '\n ', theirs)
    print(f'{n - wrong} of {n} searches agree' + (f', {native} of them also with pgvector' if native else '') + f' ({time.time() - t0:.0f}s)')
    sys.exit(wrong > 0)
