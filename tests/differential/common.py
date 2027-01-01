"""Shared by the comparison tests: random shops as files, and answers in a form that can be compared.
PARQUET=1 writes Parquet instead of CSV, and JSON=1 writes JSON in all the forms Rustle reads;
JSON=plain writes each number one way. DATABASE=sqlite, or the address of a Postgres, MySQL or MongoDB server to write to,
puts each shop in a database there; the server's own client has to be installed. All of them start with `test_`.
WEB=1 asks the build of Rustle for web pages, which `playground/build.sh` makes.
INSIDE=postgres, with the address of a Postgres server as DATABASE, asks the extension in `postgres/` there, and
INSIDE=rustle its other engine, or INSIDE=auto whichever it picks. TOTALS=rows or groups chooses how the SQL gets at totals. Needs psycopg.
EAGER=1 makes Rustle use the shortcuts it keeps for large tables."""
import collections, csv, decimal, datetime as dt, json, os, random, re, sqlite3, subprocess, sys, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal as D
import simulator as sim

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BATCH = os.path.join(ROOT, 'target', os.environ.get('PROFILE', 'debug'), 'examples', 'batch')
if 'WEB' in os.environ: BATCH = os.path.join(ROOT, 'tests/differential/web_batch.mjs')
SHOP = open(os.path.join(ROOT, 'examples/shop/schema.rustle')).read()
STATUS = ['Placed', 'Paid', 'Shipped', 'Cancelled']
INSIDE = os.environ.get('INSIDE')


decimal.getcontext().prec = 100  # exact; the simulator raises an overflow past 38 digits itself


def shop(seed, big=False):
    """A small shop. Seed 0 is empty, and names repeat so that ties and merges happen.
    A big one has a few quantities close to the largest Int."""
    r = random.Random(seed)
    n = lambda k: r.randint(0, k) if seed else 0
    cities = [None, 'Charlotte', 'Durham', 'Boone']
    C = [dict(id=i + 1, name=r.choice(['Ann', 'Bo', 'Cy', 'Di']), email=r.choice([None, f'u{i}@x.io']), city=r.choice(cities)) for i in range(n(26))]
    P = [dict(sku=f's{i}', name=r.choice(['Latte', 'Mug', 'Beans']), category=r.choice(['Coffee', 'Gear', 'Tea'])) for i in range(1 + n(9))]
    O = [dict(id=i + 1, customer=r.choice(C)['id'] if C and r.random() < .8 else None,
              placed=dt.date(2025, 10, 1) + dt.timedelta(r.randint(0, 150)), status=r.choice(STATUS)) for i in range(n(40))]
    I, Y = [], []
    for o in O:
        for line in range(r.randint(0, 4)):
            I.append(dict(order=o['id'], line=line + 1, product=r.choice(P)['sku'], qty=r.choice([3037000500, 2**62, 2**63 - 1]) if big and r.random() < .15 else r.randint(1, 4), price=D(r.choice([100, 250, 250, 999])) / 100))
        for _ in range(r.randint(0, 3)):
            Y.append(dict(id=len(Y) + 1, order=o['id'], amount=D(r.choice([100, 250, 500, 999])) / 100))
    return dict(customers=C, products=P, orders=O, order_items=I, payments=Y)


COLUMNS = dict(customers='id name email city', products='sku name category', orders='id customer placed status',
               order_items='order line product qty price', payments='id order amount')


def write(folder, data, columns=COLUMNS):
    os.makedirs(folder, exist_ok=True)
    if 'DATABASE' in os.environ: PLACES[folder] = write_database(folder, data, columns); return
    if 'PARQUET' in os.environ: return write_parquet(folder, data, columns)
    if 'JSON' in os.environ: return write_json(folder, data, columns)
    for t, rows in data.items():
        with open(f'{folder}/{t}.csv', 'w', newline='') as f:
            w = csv.writer(f)
            cols = columns[t].split()
            w.writerow(cols)
            w.writerows(['' if x[c] is None else x[c] for c in cols] for x in rows)


PLACES = {}


def write_database(folder, data, columns):
    """Every other shop declares its keys and references, so both what a database promises and what it doesn't are tested."""
    to = os.environ['DATABASE']
    name, strict = f'test_{os.path.basename(folder)}', os.path.basename(folder)[-1] in '02468' or INSIDE
    if to.startswith('mongodb'): return write_mongo(to, name, strict, data, columns)
    mysql, pg = to.startswith('mysql'), to.startswith('postgres')
    q = '`' if mysql else '"'
    types = dict(placed='date', day='date', a='date', b='date', at='timestamptz', c='timestamptz', d='timestamptz', price='decimal(12, 2)', amount='decimal(12, 2)' if strict or mysql else 'numeric')
    kind = lambda c: types.get(c) or ('bigint' if c in ('order', 'customer', 'line', 'qty', 'id', 'manager', 'mentor', 'k') else 'varchar(40)')
    value = lambda x: 'NULL' if x is None else str(x) if isinstance(x, (int, D)) else f"'{x}'"
    keys = dict(order_items='order line'.split(), products=['sku'])
    points = dict(orders=dict(customer='customers'), order_items=dict(order='orders', product='products'), payments=dict(order='orders'))
    sql = [f'DROP SCHEMA IF EXISTS {name} CASCADE', f'CREATE SCHEMA {name}', f'SET search_path = {name}'] if pg else []
    # Inside Postgres, only what it promises counts, and an enum is one of its own.
    if INSIDE: sql.append(f"CREATE TYPE status AS ENUM ({', '.join(map(value, STATUS))})"); types['status'] = 'status'
    if mysql: sql = [f'DROP DATABASE IF EXISTS {name}', f'CREATE DATABASE {name}', f'USE {name}']
    for t in sorted(data, key=lambda t: (t in points, t != 'orders')):
        cols, key = columns[t].split(), keys.get(t, ['id'])
        lines = [f'{q}{c}{q} {kind(c)}' + (' NOT NULL' if strict and all(x[c] is not None for x in data[t]) else '') for c in cols]
        if strict:
            lines.append(f"PRIMARY KEY ({', '.join(q + k + q for k in key)})")
            for c, to_table in points.get(t, {}).items():
                lines.append(f"FOREIGN KEY ({q}{c}{q}) REFERENCES {to_table} ({q}{keys.get(to_table, ['id'])[0]}{q})")
        sql.append(f"CREATE TABLE {t} ({', '.join(lines)})")
        rows = ['(' + ', '.join(value(x[c]) for c in cols) + ')' for x in data[t]]
        if rows: sql.append(f"INSERT INTO {t} VALUES {', '.join(rows)}")
    text = ';\n'.join(sql) + ';\n'
    if pg:
        subprocess.run(['psql', '-qX', '-v', 'ON_ERROR_STOP=1', to], input=text, text=True, check=True, stderr=subprocess.DEVNULL)
        return f'{to}{"&" if "?" in to else "?"}options=-csearch_path%3D{name}'
    if mysql:
        u = urllib.parse.urlparse(to)
        cmd = ['mysql', f'-h{u.hostname}', f'-P{u.port or 3306}', f'-u{u.username}']
        subprocess.run(cmd, input=text, text=True, check=True, env=dict(os.environ, MYSQL_PWD=u.password or ''))
        return to.rstrip('/') + '/' + name
    db = sqlite3.connect(f'{folder}/shop.db')
    db.executescript(text)
    db.close()
    return f'{folder}/shop.db'


def write_mongo(to, name, strict, data, columns):
    """Numbers of several types in one field, days as moments or as text, and nothing as null or left out. Needs pymongo."""
    import pymongo
    from bson import Decimal128, Int64
    r, client = random.Random(name), pymongo.MongoClient(to)
    client.drop_database(name)
    texts = {(t, c): r.random() < .3 for t in data for c in columns[t].split()}
    def value(t, c, x):
        if isinstance(x, D): return r.choice([Decimal128(x), Decimal128(f'{x}0' if '.' in str(x) else x), float(x), *([int(x)] if x == int(x) else [])])
        if isinstance(x, int) and not isinstance(x, bool): return r.choice([Int64(x), *([float(x)] if abs(x) < 10**15 else []), *([x] if abs(x) < 2**31 else [])])
        if isinstance(x, (dt.date, dt.datetime)) and not texts[t, c]: return dt.datetime.fromisoformat(str(x))
        return None if x is None else str(x)
    for t, rows in data.items():
        table = client[name].create_collection(t)
        docs = [{c: value(t, c, x[c]) for c in columns[t].split() if x[c] is not None or r.random() < .5} for x in rows]
        if docs: table.insert_many(docs)
        if strict: table.create_index(dict(order_items=['order', 'line'], products=['sku']).get(t, ['id']), unique=True)
    return to.split('?')[0].rstrip('/') + '/' + name + ('?' + to.split('?')[1] if '?' in to else '')


def write_json(folder, data, columns):
    """Lists and lines, with spaces anywhere, fields in any order, nothing as null or left out, and numbers written in several ways."""
    r = random.Random(folder[-6:] + str(sum(map(len, data.values()))))
    gap = lambda: r.choice(['', '', '', ' ', '  '])
    def number(x):
        ways = [str(x), f'"{x}"']
        if isinstance(x, D): ways += [f'{x}0' if '.' in str(x) else f'{x}.0', f'{x * 10:f}e-1']
        else: ways += [f'{x}.0', f'{x}E0']
        return r.choice(ways)
    def value(c, x):
        if x is None: return 'null'
        # In a text or a key, how a number is written makes a difference.
        if isinstance(x, (int, D)): return number(x) if c in ('qty', 'price', 'amount') and os.environ['JSON'] != 'plain' else str(x)
        return json.dumps(str(x), ensure_ascii=r.random() < .5)
    for t, rows in data.items():
        cols, lines = columns[t].split(), []
        for x in rows:
            some = [c for c in cols if x[c] is not None or r.random() < .5]
            r.shuffle(some)
            extra = ['"more": {"id": [1, "}"], "x": null}'] if r.random() < .2 else []
            lines.append('{' + f',{gap()}'.join([f'{gap()}{json.dumps(c)}{gap()}:{gap()}{value(c, x[c])}' for c in some] + extra) + gap() + '}')
        form = r.choice(['jsonl', 'ndjson', 'json', 'list', 'joined'])
        text = {'list': '[' + ',\n'.join(lines) + ']', 'joined': gap().join(lines)}.get(form, '\n'.join(lines + ['']))
        with open(f'{folder}/{t}.{form if "json" in form or form == "ndjson" else "json"}', 'w') as f: f.write(text)


def write_parquet(folder, data, columns):
    """Many tiny row groups, so that queries cross from one to the next all the time."""
    import pyarrow as pa, pyarrow.parquet as pq
    INSTANT = pa.timestamp('us', 'UTC')
    types = dict(placed=pa.date32(), day=pa.date32(), a=pa.date32(), b=pa.date32(), at=INSTANT, c=INSTANT, d=INSTANT, price=pa.decimal128(12, 2), amount=pa.decimal128(12, 2))
    for t, rows in data.items():
        kind = lambda c: types.get(c) or (pa.int64() if c in ('order', 'customer', 'line', 'qty', 'id', 'manager', 'mentor', 'k') else pa.string())
        cols = {c: pa.array([x[c] for x in rows], kind(c)) for c in columns[t].split()}
        # Decimals are stored either as bytes or as whole numbers, which are read in different ways.
        pq.write_table(pa.table(cols), f'{folder}/{t}.parquet', row_group_size=7, store_decimal_as_integer=len(rows) % 3 > 0)


def key(x):
    return repr(x)


def from_sim(v, t):
    """A simulator value as plain Python, with sets sorted."""
    if t.k in ('Set', 'List'):
        out = [from_sim(x, t.a) for x in v]
        return out if t.k == 'List' else sorted(out, key=key)
    if t.k == 'Rec':
        return tuple((n, from_sim(v.f[n], u)) for n, u in sorted(t.a.items()) if n not in t.virt)
    if t.k == 'Opt':
        return None if v is None else from_sim(v.v, t.a)
    if t.k == 'Enum':
        return v.n
    if t.k == 'Decimal':
        return D(v).normalize() + 0
    return v


def from_json(v, t, top=False):
    if t.k in ('Set', 'List'):
        rec = t.a.k == 'Rec'
        out = [from_json(x if rec or not top else x['value'], t.a) for x in v]
        return out if t.k == 'List' else sorted(out, key=key)
    if top:
        v = v[0] if t.k == 'Rec' else v[0]['value']
    if v is None:
        return None
    if t.k == 'Opt':
        return from_json(v, t.a)
    if t.k == 'Rec':
        return tuple((n, from_json(v[n], u)) for n, u in sorted(t.a.items()) if n not in t.virt)
    if t.k == 'Decimal':
        return D(v).normalize() + 0
    if t.k == 'Date':
        return dt.date.fromisoformat(v)
    return v


def inside(jobs, number):
    """Runs jobs through the extension of Postgres."""
    import psycopg
    out = []
    with psycopg.connect(os.environ['DATABASE'], autocommit=True) as db:
        db.adapters.register_loader('json', psycopg.types.string.TextLoader)
        db.execute("SET statement_timeout = '60s'")
        if 'TOTALS' in os.environ: db.execute(f"SET rustle.totals = {os.environ['TOTALS']}")
        for j in jobs:
            db.execute(f"SET search_path = {j['data'].split('%3D')[-1]}, public")
            # The schema is all up to the end of the last table.
            cut = max(m.end() for m in re.finditer(r'^(table|enum)\b[^}]*\}\n?', j['src'], re.M))
            try: rows = db.execute('SELECT * FROM rustle(%s, %s, %s, %s)', (j['src'][cut:], json.dumps(j['params']), j['src'][:cut], INSIDE)).fetchall()
            except psycopg.OperationalError: raise
            except psycopg.Error as e:
                # Postgres has its own words for numbers that don't fit.
                out.append(dict(error=('overflow: ' if e.sqlstate == '22003' else '') + e.diag.message_primary)); continue
            out.append(dict(rows=[json.loads(x, parse_float=number) for x, in rows]))
    return out


def rust(jobs, workers=4, number=D):
    """Runs jobs through the Rust build, split over a few processes."""
    jobs = [dict(j, data=PLACES.get(j['data'], j['data'])) for j in jobs]

    def part(js):
        if INSIDE: return inside(js, number)
        p = subprocess.run([BATCH], input='\n'.join(map(json.dumps, js)) + '\n', capture_output=True, text=True)
        out = [json.loads(x, parse_float=number) for x in p.stdout.splitlines()]
        assert len(out) == len(js), f'stopped after {len(out)} of {len(js)}: {js[len(out)]["src"][-600:]}\n{p.stderr[-800:]}'
        return out
    cuts = [jobs[i::workers] for i in range(workers)]
    with ThreadPoolExecutor(workers) as ex:
        res = list(ex.map(lambda c: part(c) if c else [], cuts))
    return [res[i % workers][i // workers] for i in range(len(jobs))]
