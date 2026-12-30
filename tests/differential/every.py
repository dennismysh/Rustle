"""Steps in time by `every`, and rows counted by the range they fall in, against the same worked out here.
Usage: every.py QUERIES SEED. EAGER, PARQUET and DATABASE work as in random_queries.py."""
import calendar, tempfile, time
from common import *

DATES = ['day', 'week', 'month', 'year']
SCHEMA = '''table spans { key id: Int  a: Date?  b: Date?  c: Instant?  d: Instant?  k: Int }
table events { key id: Int  day: Date?  at: Instant?  k: Int  amount: Decimal }
param from: Date
param to: Date
'''
COLS = dict(spans='id a b c d k', events='id day at k amount')
utc = dt.timezone.utc
show = lambda x: x.strftime('%Y-%m-%dT%H:%M:%SZ') if isinstance(x, dt.datetime) else x.isoformat()
length = dict(minute=dt.timedelta(minutes=1), hour=dt.timedelta(hours=1), day=dt.timedelta(1), week=dt.timedelta(7))


def step(a, n, unit):
    if unit in length: return a + n * length[unit]
    y, m = divmod(a.year * 12 + a.month - 1 + n * (12 if unit == 'year' else 1), 12)
    return a.replace(year=y, month=m + 1, day=min(a.day, calendar.monthrange(y, m + 1)[1]))


def steps(a, b, n, unit):
    out, i = [], 0
    while a is not None and b is not None and step(a, n * i, unit) <= b:
        out.append((step(a, n * i, unit), step(a, n * (i + 1), unit)))
        i += 1
    return out


def case(r):
    day = lambda most=400: dt.date(2023, 11, 1) + dt.timedelta(r.choice([0, 30, 59, 91, 119]) if r.random() < .3 else r.randint(0, most))
    at = lambda: dt.datetime.combine(day(), dt.time(r.randint(0, 23), r.choice([0, 0, 30, 59]), r.choice([0, 0, 59])), utc)
    some = lambda f: None if r.random() < .1 else f()
    spans = [dict(id=i, a=some(day), b=some(day), c=some(at), d=some(at), k=r.randint(0, 3)) for i in range(r.randint(0, 25))]
    events = [dict(id=i, day=some(day), at=some(at), k=r.randint(0, 3), amount=D(r.randint(1, 999)) / 100) for i in range(r.choice([0, 1, 40, 400]))]
    p = dict([('from', day()), ('to', day(700))])
    instants = r.random() < .5
    unit = r.choice(DATES + ['hour'] * 2 if instants else DATES)
    n = r.choice([1, 1, 2, 3, 5, 12]) * (7 if unit == 'hour' else 1)
    word, col = f'{n}.{unit}{"s" if n > 1 else ""}', 'at' if instants else 'day'
    a, b = ('c', 'd') if instants else ('a', 'b')
    # The ranges: steps from one end to another, steps of every span, or the spans themselves, which overlap.
    kind = r.choice(['fixed', 'found', 'each', 'spans'])
    if kind == 'fixed' and instants: kind = 'found'
    if kind == 'fixed': src, rows = f'every {word} from from to to as w', [(None, 0, *x) for x in steps(p['from'], p['to'], n, unit)]
    if kind == 'found':
        have = [e[col] for e in events if e[col]]
        ends = f'(events | flatten {col} as x | min(x))', f'(events | flatten {col} as x | max(x))'
        src, rows = f'every {word} from {ends[0]} to {ends[1]} as w', [(None, 0, *x) for x in (steps(min(have), max(have), n, unit) if have else [])]
    if kind == 'each':
        src = f'(spans as s | flatten every {word} from s.{a} to s.{b} as x | select {{ s.id, s.k, x.start, x.next }}) as w'
        rows = [(s['id'], s['k'], *x) for s in spans for x in steps(s[a], s[b], n, unit)]
    if kind == 'spans':
        src = f'(spans as s | flatten s.{a} as x | flatten s.{b} as y | select {{ s.id, s.k, start: x, next: y }}) as w'
        rows = [(s['id'], s['k'], s[a], s[b]) for s in spans if s[a] and s[b]]
    name = 'w.id, ' if kind in ('each', 'spans') else ''
    low, high, what = r.choice(['>=', '>=', '>']), r.choice(['<', '<', '<=']), r.random()
    v = 'x' if what < .25 else col
    turn = {'>=': '<=', '>': '<', '<': '>', '<=': '>='}
    conds = [f'{v} {low} w.start' if r.random() < .7 else f'w.start {turn[low]} {v}', f'{v} {high} w.next' if r.random() < .7 else f'w.next {turn[high]} {v}']
    r.shuffle(conds)
    more = r.random() < .3 and name
    if more: conds.append('k != w.k')
    if r.random() < .2: conds.append('k < 3'); less = True
    else: less = False
    within = lambda w: [e for e in events if e[col] and (e[col] >= w[2] if low == '>=' else e[col] > w[2])
                        and (e[col] < w[3] if high == '<' else e[col] <= w[3]) and (not more or e['k'] != w[1]) and (not less or e['k'] < 3)]
    inner = f'events | flatten {col} as x | where {" && ".join(conds)}' if v == 'x' else f'events | where {" && ".join(conds)}'
    if v != 'x':  # an optional column has to be known first
        inner = f'events | flatten {col} as y | where {" && ".join(c.replace(col, "y", 1) if c.startswith(col) else c[:-len(col)] + "y" if c.endswith(col) else c for c in conds)}'
    head = lambda w: ({'id': w[0]} if name else {}) | {'start': show(w[2]), 'next': show(w[3])}
    shape = r.choice(['totals', 'totals', 'rows', 'empty', 'pairs'])
    if shape == 'totals':
        q = f'{src} | select {{ {name}w.start, w.next, n: ({inner} | count), t: ({inner} | sum(amount)) }}'
        want = [head(w) | dict(n=len(within(w)), t=sum((e['amount'] for e in within(w)), D(0))) for w in rows]
    if shape == 'rows':
        q = f'{src} | select {{ {name}w.start, w.next, best: ({inner} | sort -amount, id | take 3 | select {{ e: id }}) }}'
        want = [head(w) | dict(best=[{'e': e['id']} for e in sorted(within(w), key=lambda e: (-e['amount'], e['id']))[:3]]) for w in rows]
    if shape == 'empty':
        q = f'{src} | where ({inner} | empty) | select {{ {name}w.start, w.next }}'
        want = [head(w) for w in rows if not within(w)]
    if shape == 'pairs':
        q = f'{src} | flatten ({inner} | select {{ e: id }}) as z | select {{ {name}w.start, w.next, z.e }}'
        want = [head(w) | {'e': e['id']} for w in rows for e in within(w)]
    return dict(spans=spans, events=events), q, {k: show(v) for k, v in p.items()}, want


def plain(x):
    """Instants without their fractions and numbers without their trailing zeros."""
    if isinstance(x, dict): return tuple(sorted((k, plain(v)) for k, v in x.items()))
    if isinstance(x, list): return tuple(map(plain, x))
    if isinstance(x, str) and x[:1].isdigit() and 'T' in x: return x.replace('.000000', '').replace('+00:00', 'Z')
    return x if isinstance(x, (str, type(None))) else D(str(x)).normalize()


if __name__ == '__main__':
    n, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    wrong, jobs, wants, found = 0, [], [], 0
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(n):
            data, q, params, want = case(random.Random(f'{seed}-{i}'))
            folder = f'{tmp}/e{i}'
            text = 'PARQUET' not in os.environ
            write(folder, {t: [{k: show(v) if text and isinstance(v, dt.date) else v for k, v in x.items()} for x in rows] for t, rows in data.items()}, COLS)
            jobs.append(dict(src=SCHEMA + q, data=PLACES.get(folder, folder), params=params))
            wants.append(want)
        for i, (job, want, got) in enumerate(zip(jobs, wants, rust(jobs))):
            found += len(want) > 0
            if 'rows' in got and collections.Counter(map(plain, want)) == collections.Counter(map(plain, got['rows'])): continue
            wrong += 1
            if wrong < 4: print(i, job['src'].split('\n')[-1], '\n ', job['params'], '\n ', str(want)[:400], '\n ', str(got)[:400])
    print(f'{n - wrong} of {n} answers agree, {found} of them with rows ({time.time() - t0:.0f}s)')
    sys.exit(wrong > 0)
