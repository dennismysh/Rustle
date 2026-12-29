"""Shared by the comparison tests: random shops as files, and answers in a form that can be compared.
PARQUET=1 writes Parquet instead of CSV, and EAGER=1 makes Rustle use the shortcuts it keeps for large tables."""
import collections, csv, decimal, datetime as dt, json, os, random, subprocess, sys
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal as D
import simulator as sim

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BATCH = os.path.join(ROOT, 'target', os.environ.get('PROFILE', 'debug'), 'examples', 'batch')
SHOP = open(os.path.join(ROOT, 'examples/shop/schema.rustle')).read()
STATUS = ['Placed', 'Paid', 'Shipped', 'Cancelled']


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
    if 'PARQUET' in os.environ: return write_parquet(folder, data, columns)
    for t, rows in data.items():
        with open(f'{folder}/{t}.csv', 'w', newline='') as f:
            w = csv.writer(f)
            cols = columns[t].split()
            w.writerow(cols)
            w.writerows(['' if x[c] is None else x[c] for c in cols] for x in rows)


def write_parquet(folder, data, columns):
    """Many tiny row groups, so that queries cross from one to the next all the time."""
    import pyarrow as pa, pyarrow.parquet as pq
    types = dict(placed=pa.date32(), price=pa.decimal128(12, 2), amount=pa.decimal128(12, 2))
    for t, rows in data.items():
        kind = lambda c: types.get(c) or (pa.int64() if c in ('order', 'customer', 'line', 'qty', 'id', 'manager', 'mentor') else pa.string())
        cols = {c: pa.array([x[c] for x in rows], kind(c)) for c in columns[t].split()}
        pq.write_table(pa.table(cols), f'{folder}/{t}.parquet', row_group_size=7)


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


def rust(jobs, workers=4):
    """Runs jobs through the Rust build, split over a few processes."""
    def part(js):
        p = subprocess.run([BATCH], input='\n'.join(map(json.dumps, js)) + '\n', capture_output=True, text=True)
        out = [json.loads(x, parse_float=D) for x in p.stdout.splitlines()]
        assert len(out) == len(js), f'stopped after {len(out)} of {len(js)}: {js[len(out)]["src"][-600:]}\n{p.stderr[-800:]}'
        return out
    cuts = [jobs[i::workers] for i in range(workers)]
    with ThreadPoolExecutor(workers) as ex:
        res = list(ex.map(lambda c: part(c) if c else [], cuts))
    return [res[i % workers][i // workers] for i in range(len(jobs))]
