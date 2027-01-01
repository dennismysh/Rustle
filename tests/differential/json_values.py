"""Random JSON documents read by random queries, against the same reads done here on Python's own JSON parser.
Also breaks documents at random and checks that both sides agree on which are still JSON.
Usage: json_values.py QUERIES SEED. PARQUET, JSON and DATABASE work as in common.py."""
import re, tempfile, time
from common import *

NUMBERS = ['0', '-0', '7', '41', '41.0', '-3', '1.50', '2.675', '0.125', '-0.5', '1e3', '12E-1', '1.5e+2', '9007199254740993',
           '9223372036854775807', '9223372036854775808', '-9223372036854775808', '0.1000000000000000055', '1e30', '1e-30',
           '123456789012345678901234567890.123', '99999999999999999999.995']
WILD = ['1e400', '1e-400', '1E99999999999999999999', '0e99999999999999999999', '9' * 60, '0.' + '9' * 60]
STRINGS = ['', 'a', 'b', 'Oslo', '7', ' 7', '007', '-3', '+3', '1e2', '2.5', '.5', '5.', 'true', 'null', 'é', '😀', 'q"q', 'b\\s', 'x\ny',
           '{"a":1}', '2026-01-31', '2026-02-30', '2026-01-31T10:00:00Z', '2026-01-31T10:00:00+02:00', '2024-02-29T23:59:59.5-09:30',
           '2026-01-31T10:00:00', '2026-13-01T00:00:00Z']
NAMES = ['a', 'b', 'lines', 'qty', 'x y', 'é', "a'b", '']
MOST = 10**38


class Num(str):
    """A number as it was written."""


def text(r, s, odd):
    if odd and r.random() < .3: return '"' + ''.join(f'\\u{ord(c):04x}' if ord(c) < 65536 else c for c in s) + '"'
    return json.dumps(s, ensure_ascii=r.random() < .5)


def document(r, depth, odd):
    """The text of a value. An odd one repeats names and holds what only a file can."""
    k = r.random()
    if depth and k < .75:
        gap = lambda: r.choice(['', '', ' ', '  '] + (['\n', '\t', '\r\n'] if odd else []))
        inner = [document(r, depth - 1, odd) for _ in range(r.randint(0, 4))]
        if k < .5:
            names = [r.choice(NAMES) for _ in inner] if odd else r.sample(NAMES, len(inner))
            inner = [f'{text(r, n, odd)}{gap()}:{gap()}{v}' for n, v in zip(names, inner)]
        a, b = '{}' if k < .5 else '[]'
        return a + gap() + (gap() + ',' + gap()).join(inner) + gap() + b
    if k < .8 or r.random() < .1: return r.choice(['true', 'false', 'null'])
    return r.choice(NUMBERS + (WILD if odd else [])) if r.random() < .55 else text(r, r.choice(STRINGS), odd)


def loads(s):
    def bad(x): raise ValueError(x)
    return json.loads(s, parse_int=Num, parse_float=Num, parse_constant=bad)


def walk(v, path):
    for p in path:
        if isinstance(p, str): v = v.get(p) if isinstance(v, dict) else None
        else: v = v[p] if isinstance(v, list) and p < len(v) else None
    return v


def kind(v):
    if isinstance(v, bool): return 'bool'
    return 'number' if isinstance(v, Num) else {dict: 'object', list: 'list', str: 'text', type(None): 'none'}[type(v)]


def number(v):
    ok = kind(v) in ('text', 'number') and re.fullmatch(r'-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?', v)
    if not ok: return None
    m, _, e = v.lower().partition('e')
    # Past what fits and what rounds to zero, the exponent makes no difference.
    return D(m).scaleb(max(-9999, min(9999, int(e or 0))))


def read(v, how):
    if how == 'json': return v
    if how == 'kind': return kind(v)
    if how == 'text': return str(v) if kind(v) in ('text', 'number') else None
    if how == 'bool': return v if kind(v) == 'bool' else None
    if how in ('date', 'instant'):
        if kind(v) != 'text': return None
        try:
            if how == 'date': return dt.date.fromisoformat(v) if re.fullmatch(r'\d{4}-\d\d-\d\d', v) else None
            if not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)', v): return None
            return dt.datetime.fromisoformat(v)
        except ValueError: return None
    n = number(v)
    if n is None: return None
    if how == 'int': return int(n) if n == n.to_integral_value() and -2**63 <= n < 2**63 else None
    if n and n.adjusted() > 60: return None
    n = int((n * 10**how).to_integral_value(decimal.ROUND_HALF_EVEN))
    return D(n).scaleb(-how) if abs(n) < MOST else None


def plain(v, how):
    """Rust's answer, in the form `read` gives."""
    if v is None: return None
    if how == 'json': return simple(v)
    if how == 'date': return dt.date.fromisoformat(v)
    if how == 'instant': return dt.datetime.fromisoformat(v)
    return v


def exact(v):
    """A few exponents are too large even for Python, so those numbers stay as they were written."""
    try: return D(v)
    except decimal.InvalidOperation: return Num(v)


def simple(v):
    if isinstance(v, dict): return {k: simple(x) for k, x in v.items()}
    if isinstance(v, list): return [simple(x) for x in v]
    return ('n', exact(v)) if isinstance(v, (Num, int, D)) and not isinstance(v, bool) else v


def path(r, most=3):
    return [r.choice(NAMES) if r.random() < .75 else r.randint(0, 3) for _ in range(r.randint(0, most))]


def steps(p):
    out = ''
    for x in p:
        if isinstance(x, int): out += f'.at({x})'
        elif re.fullmatch('[a-z]+', x): out += '.' + x
        else: out += '.get("' + x + '")'
    return out


HOWS = ['json', 'text', 'int', 'bool', 'date', 'instant', 'kind', 0, 2, 12, 20]


def call(h): return '' if h == 'json' else f'.decimal({h})' if isinstance(h, int) else f'.{h}()'


def plenty(r):
    """A query, and what it gives as a function of the documents, which are pairs of an id and a value."""
    p, q, h = path(r), path(r, 2), r.choice(HOWS)
    parts = lambda v: list(enumerate(v)) if isinstance(v, list) else []
    named = lambda v: list(v.items()) if isinstance(v, dict) else []
    names = r.random() < .4
    if names: parts = named
    inside, key = ('entries', 'name') if names else ('items', 'at')
    show = lambda v, h: simple(read(v, h)) if h == 'json' else read(v, h)
    nums = lambda v: sum(read(walk(x, q), 2) or 0 for _, x in parts(walk(v, p)))
    n = r.randrange(7)
    if n < 2:
        hows = [(path(r), r.choice(HOWS)) for _ in range(4)]
        fields = ', '.join(f'x{i}: data{steps(p)}{call(h)}' for i, (p, h) in enumerate(hows))
        return (f'docs | select {{ id, {fields} }}', dict({f'x{i}': h for i, (_, h) in enumerate(hows)}, id=None),
                lambda ds: [dict({f'x{i}': show(walk(v, p), h) for i, (p, h) in enumerate(hows)}, id=i_) for i_, v in ds])
    if n == 2:
        return (f'docs | flatten data{steps(p)}.{inside}() as l | select {{ id, k: l.{key}, x: l.value{steps(q)}{call(h)} }}', dict(id=None, k=None, x=h),
                lambda ds: [dict(id=i, k=k, x=show(walk(x, q), h)) for i, v in ds for k, x in parts(walk(v, p))])
    if n == 3:
        src = f'data{steps(p)}.{inside}()'
        return (f'docs | select {{ id, n: {src} | count, s: {src} | sum(value{steps(q)}.decimal(2) ?? 0), m: {src} | max(value{steps(q)}.kind()) }}', dict(id=None, n=None, s=2, m=None),
                lambda ds: [dict(id=i, n=len(parts(walk(v, p))), s=nums(v), m=max((kind(walk(x, q)) for _, x in parts(walk(v, p))), default=None)) for i, v in ds])
    if n == 4:
        return (f'(docs | group data{steps(p)}.kind() as k) | select {{ k, n: rows | count, s: rows | flatten data{steps(p)}.{inside}() as l | sum(l.value{steps(q)}.decimal(2) ?? 0) }}', dict(k=None, n=None, s=2),
                lambda ds: [dict(k=k, n=len(vs), s=sum(map(nums, vs))) for k, vs in groups(ds, lambda v: kind(walk(v, p)))])
    if n == 5:
        return (f'docs | where (data{steps(p)}.{inside}() | any(value{steps(q)}.int() is some)) | select {{ id, x: data }}', dict(id=None, x='json'),
                lambda ds: [dict(id=i, x=simple(v)) for i, v in ds if any(read(walk(x, q), 'int') is not None for _, x in parts(walk(v, p)))])
    first = lambda v: [dict(k=k, v=simple(x)) for k, x in sorted(parts(walk(v, p)), key=lambda x: x[0], reverse=True)[:2]]
    return (f'docs | select {{ id, x: data{steps(p)}.{inside}() | sort {key} desc | take 2 | select {{ k: {key}, v: value }} }}', dict(id=None, x='rows'),
            lambda ds: [dict(id=i, x=first(v)) for i, v in ds])


def groups(ds, f):
    out = {}
    for _, v in ds: out.setdefault(f(v), []).append(v)
    return out.items()


def put(folder, docs, kind):
    """Stores the documents and returns them as the database prints them."""
    os.makedirs(folder)
    to = os.environ.get('DATABASE')
    if not to:
        if 'PARQUET' in os.environ:
            import pyarrow as pa, pyarrow.parquet as pq
            pq.write_table(pa.table({'id': list(range(len(docs))), 'data': pa.array(docs, pa.string())}), f'{folder}/docs.parquet', row_group_size=7)
        elif 'JSON' in os.environ:
            with open(f'{folder}/docs.json', 'w') as f: f.write('[' + ',\n'.join(f'{{"id": {i}, "data": {d}}}' for i, d in enumerate(docs)) + ']')
        else:
            with open(f'{folder}/docs.csv', 'w', newline='') as f: csv.writer(f).writerows([['id', 'data'], *enumerate(docs)])
        return docs
    if to == 'sqlite':
        db = sqlite3.connect(f'{folder}/shop.db')
        db.execute(f'create table docs (id integer primary key, data {kind} not null)')
        db.executemany('insert into docs values (?, ?)', enumerate(docs))
        db.commit()
        PLACES[folder] = f'{folder}/shop.db'
        return [x[0] for x in db.execute('select cast(data as text) from docs order by id')]
    name, my = f'test_{os.path.basename(folder)}', to.startswith('mysql')
    quote = lambda s: "'" + (s.replace('\\', '\\\\') if my else s).replace("'", "''") + "'"
    rows = ', '.join(f'({i}, {quote(d)})' for i, d in enumerate(docs))
    make = f'DROP DATABASE IF EXISTS {name}; CREATE DATABASE {name}; USE {name}' if my else f'DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}; SET search_path = {name}'
    show = 'CAST(data AS CHAR)' if my else 'data::text'
    sql = f'{make}; CREATE TABLE docs (id int primary key, data {kind} not null); INSERT INTO docs VALUES {rows}; SELECT {show} FROM docs ORDER BY id;'
    u = urllib.parse.urlparse(to)
    cmd = ['mysql', '--default-character-set=utf8mb4', '-N', '--raw', f'-h{u.hostname}', f'-P{u.port or 3306}', f'-u{u.username}'] if my else ['psql', '-qXAt', '-v', 'ON_ERROR_STOP=1', to]
    out = subprocess.run(cmd, input=sql, text=True, check=True, stdout=subprocess.PIPE, env=dict(os.environ, MYSQL_PWD=u.password or '')).stdout
    PLACES[folder] = to.rstrip('/') + '/' + name if my else f'{to}{"&" if "?" in to else "?"}options=-csearch_path%3D{name}'
    out = out.rstrip('\n').split('\n')
    assert len(out) == len(docs)
    return out


def damage(r, s):
    for _ in range(r.randint(1, 2)):
        i, j = r.randint(0, len(s)), r.randint(0, 2)
        s = s[:i] + r.choice(['', '', *'{}[],:"\\0e.-+tfn ']) + s[i + j:]
    return s


def is_json(s):
    try: loads(s)
    except ValueError: return False
    return True


if __name__ == '__main__':
    n, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    r, to = random.Random(seed), os.environ.get('DATABASE', '')
    kinds = ['json', 'longtext'] if to.startswith('mysql') else ['jsonb', 'json', 'text']
    wrong, some = 0, 0
    with tempfile.TemporaryDirectory() as tmp:
        jobs, want, sets = [], [], []
        for i in range(12):
            docs = [document(r, 4, not to) for _ in range(r.randint(1, 40))]
            sets.append([(i, loads(d)) for i, d in enumerate(put(f'{tmp}/{i}', docs, kinds[i % len(kinds)]))])
        for _ in range(n):
            i, (q, hows, f) = r.randrange(12), plenty(r)
            jobs.append(dict(src='table docs { key id: Int  data: Json }\n' + q, data=f'{tmp}/{i}', params={}))
            want.append((q, hows, f(sets[i])))
        for (q, hows, a), got in zip(want, rust(jobs, number=exact)):
            b = got.get('error')
            if b is None:
                clean = lambda n, v: [dict(k=x['k'], v=simple(x['v'])) for x in v] if hows[n] == 'rows' else plain(v, hows[n])
                b = [{n: clean(n, v) for n, v in x.items()} for x in got['rows']]
                a, b = sorted(a, key=lambda x: str(x.get('id', x.get('k'))) + str(x.get('k'))), sorted(b, key=lambda x: str(x.get('id', x.get('k'))) + str(x.get('k')))
            some += a != [] and any(v is not None for x in a for k, v in x.items() if k != 'id')
            if a != b:
                wrong += 1
                if wrong < 4: print(f'{q}\n' + '\n'.join(f'  want {x}\n  got  {y}' for x, y in zip(a, b) if x != y)[:900] if isinstance(b, list) else f'{q}\n  {b}')
        print(f'{n - wrong} of {n} queries agree, {some} of them on something other than `none` ({time.time() - t0:.0f}s)')
        if not to and 'PARQUET' not in os.environ:
            t0, jobs, valid = time.time(), [], []
            for i in range(n):
                s = damage(r, document(r, 3, True))
                if not s: continue
                put(f'{tmp}/b{i}', [s], '')
                valid.append((s, is_json(s)))
                jobs.append(dict(src='table docs { key id: Int  data: Json }\ndocs | count', data=f'{tmp}/b{i}', params={}))
            bad = [(s, ok, x) for (s, ok), x in zip(valid, rust(jobs)) if ok != ('rows' in x) or not ok and not re.search("isn't JSON|bad data: docs.json, line", x['error'])]
            for s, ok, x in bad[:4]: print(f'{s!r}\n  JSON for Python: {ok}\n  Rust: {str(x)[:300]}')
            print(f'{len(valid) - len(bad)} of {len(valid)} damaged documents judged alike, {sum(not v[1] for v in valid)} of them broken ({time.time() - t0:.0f}s)')
            wrong += len(bad)
    sys.exit(wrong > 0)
