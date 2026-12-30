"""Random SQL queries, translated by `rustle from-sql`: the answer of the translation against that of the database the
SQL came from. SQLite answers by default; SERVER=postgres://… or mysql://… asks a server instead.
Usage: from_sql.py QUERIES SEED"""
import re, tempfile, time
from common import *

FROM = os.environ.get('SERVER', 'sqlite').split(':')[0]
LITE, PG, MY = FROM == 'sqlite', FROM.startswith('postgres'), FROM == 'mysql'
KINDS = dict(customers=dict(id='id', name='text', email='text?', city='text?'), products=dict(sku='sku', name='text', category='text'),
             orders=dict(id='id', customer='customers?', placed='date', status='status'),
             order_items=dict(order='orders', line='int', product='products', qty='int', price='num'), payments=dict(id='id', order='orders', amount='num'))
# (from, column, to, key): the joins that the schema has a reference for.
LINKS = [('orders', 'customer', 'customers', 'id'), ('order_items', 'order', 'orders', 'id'), ('order_items', 'product', 'products', 'sku'), ('payments', 'order', 'orders', 'id')]
WORDS = dict(name=['Ann', 'Bo', 'Latte', 'Mug'], city=['Charlotte', 'Durham', 'Oslo'], email=['u1@x.io', 'u3@x.io'], category=['Coffee', 'Gear', 'Tea'])
Q = '`' if MY else '"'


class Gen:
    def __init__(self, r): self.r, self.n, self.quiet = r, 0, r.random() < .5

    def pick(self, *xs): return self.r.choice(xs)
    def maybe(self, p): return self.r.random() < p
    def alias(self, t): self.n += 1; return f'{t[0]}{self.n}'

    def col(self, scope, kind, sure=False):
        """A column of this kind of some table in scope, or nothing."""
        got = [(a, c) for a, t in scope for c, k in KINDS[t].items() if (k == kind or not sure and k == kind + '?')]
        if not got: return None
        a, c = self.r.choice(got)
        return f'{a}.{Q}{c}{Q}', c

    def num(self, scope, d=1):
        k = self.r.random()
        if d and k < .3: return f'({self.num(scope, d - 1)} {self.pick("+", "-", "*")} {self.num(scope, d - 1)})'
        if d and k < .4: return f'case when {self.cond(scope, 0)} then {self.num(scope, 0)} {self.pick("", "else " + self.num(scope, 0))} end'
        if d and k < .46: return f'coalesce({self.num(scope, 0)}, {self.r.randint(0, 3)})'
        if d and k < .52: return f'nullif({self.num(scope, 0)}, {self.r.randint(0, 3)})'
        if d and k < .56: return f'abs({self.num(scope, 0)})'
        if d and k < .6: return f'{"char_length" if MY else "length"}({self.text(scope, 0)[0]})'
        if d and k < .64 and (c := self.col(scope, 'date')): return self.part(c[0], self.pick('month', 'day'))
        c = self.col(scope, self.pick('int', 'num')) if self.maybe(.8) else None
        return c[0] if c else str(self.r.randint(0, 5))

    def text(self, scope, d=1):
        c = self.col(scope, 'text')
        if not c: return self.r.choice(["'x'", "'Bo'"]), 'name'
        k = self.r.random()
        if d and k < .12: return f'coalesce({c[0]}, {self.text(scope, 0)[0]})', c[1]
        if d and k < .2: return f'{self.pick("lower", "upper")}({c[0]})', c[1]
        if d and k < .26 and not MY: return f"({c[0]} || '-' || {self.text(scope, 0)[0]})", c[1]
        if d and k < .34: return f"{self.pick('substr', 'substring')}({c[0]}, {self.r.randint(1, 4)}{self.pick('', f', {self.r.randint(0, 3)}')})", c[1]
        if d and k < .38 and (e := self.col(scope, 'date')):
            how = self.pick(('%Y', 'YYYY'), ('%m', 'MM'), ('%d', 'DD'))
            if how[0] != '%Y': return (f"strftime('{how[0]}', {e[0]})" if LITE else f"to_char({e[0]}, '{how[1]}')" if PG else f"date_format({e[0]}, '{how[0]}')"), c[1]
        return c

    def part(self, x, unit):
        return f"cast(strftime('{'%m' if unit == 'month' else '%d'}', {x}) as int)" if LITE else f'extract({unit} from {x})'

    def over(self, scope):
        """A function with OVER. The keys of all tables say which row is which."""
        keys = [f'{a}.{Q}{c}{Q}' for a, t in scope for c in (('order', 'line') if t == 'order_items' else ('sku',) if t == 'products' else ('id',))]
        by = f"partition by {', '.join(self.text(scope, 0)[0] for _ in range(self.pick(1, 1, 2)))} " if self.maybe(.6) else ''
        by = '' if "'" in by else by
        k = self.pick('row_number', 'rank', 'total', 'running', 'lag', 'lead')
        order = f"order by {', '.join(x + self.pick('', ' desc') for x in keys)}"
        if k == 'rank': return f"rank() over ({by}order by {self.text(scope, 0)[0]}{self.pick('', ' desc')})"
        if k == 'total': return f'{self.agg(scope, {scope[0][0]})} over ({by})'
        if k == 'running': return f"{self.pick('count(*)', f'sum({self.num(scope, 0)})')} over ({by}{order} rows unbounded preceding)"
        if k in ('lag', 'lead'): return f"{k}({self.col(scope, self.pick('text', 'date', 'int')) and self.text(scope, 0)[0]}) over ({by}{order})"
        return f'row_number() over ({by}{order})'

    def cond(self, scope, d=2):
        k = self.r.random()
        if d and k < .3: return f'({self.cond(scope, d - 1)} {self.pick("and", "or")} {self.cond(scope, d - 1)})'
        if d and k < .4: return f'not ({self.cond(scope, d - 1)})'
        if d and k < .5: return self.sub(scope)
        op = self.pick('=', '<>', '<', '<=', '>', '>=')
        what = self.pick('num', 'text', 'text', 'null', 'date', 'status', 'in', 'between', 'like', 'refs')
        if what == 'text':
            t, c = self.text(scope)
            return f"{t} {op} {self.pick(repr(self.r.choice(WORDS.get(c, ['x']))), self.text(scope, 0)[0])}"
        if what == 'null':
            c = self.col(scope, 'text') or self.col(scope, 'customers')
            if c: return f'{c[0]} is {self.pick("", "not ")}null'
        if what == 'date':
            c, e = self.col(scope, 'date'), self.col(scope, 'date')
            if c: return f"{c[0]} {op} {self.pick(e[0], repr(str(dt.date(2025, 10, 1) + dt.timedelta(self.r.randint(0, 150)))))}"
        if what == 'status':
            c = self.col(scope, 'status')
            if c and self.maybe(.5): return f"{c[0]} {self.pick('=', '<>')} '{self.r.choice(STATUS)}'"
            if c: return f"{c[0]} {self.pick('in', 'not in')} ('{self.r.choice(STATUS)}', '{self.r.choice(STATUS)}')"
        if what == 'in':
            t, c = self.text(scope, 0)
            return f"{t} {self.pick('in', 'not in')} ({', '.join(repr(self.r.choice(WORDS.get(c, ['x']))) for _ in range(2))}{self.pick('', '', ', null')})"
        if what == 'between':
            return f"{self.num(scope, 0)} {self.pick('between', 'not between')} {self.r.randint(0, 3)} and {self.r.randint(1, 5)}"
        if what == 'like':
            return f"{self.text(scope, 0)[0]} {self.pick('like', 'not like')} '{self.pick('%o%', 'C%', '%s', 'Bo', '%', 'b%', 'B_', '_o%', '%a%e', 'L%t%e', '_%', '__')}'"
        if what == 'refs':
            got = [(a, c, t2) for a, t in scope for (t1, c, t2, _) in LINKS if t1 == t]
            keys = [(a, t) for a, t in scope if t in ('customers', 'orders')]
            pairs = [f'{a}.{Q}{c}{Q} {self.pick("=", "<>")} {b}.id' for a, c, t in got for b, u in keys if t == u]
            if pairs: return self.r.choice(pairs)
        return f'{self.num(scope, min(d, 1))} {op} {self.num(scope, 0)}'

    def linked(self, scope, tables=None):
        """A table with a condition that joins it to one in scope."""
        got = [(a, l, True) for a, t in scope for l in LINKS if l[0] == t] + [(a, l, False) for a, t in scope for l in LINKS if l[2] == t]
        a, (t1, c, t2, k), up = self.r.choice(got)
        t = t2 if up else t1
        b = self.alias(t)
        x, y = (f'{a}.{Q}{c}{Q}', f'{b}.{k}') if up else (f'{b}.{Q}{c}{Q}', f'{a}.{k}')
        return t, b, f'{x} = {y}' if self.maybe(.5) else f'{y} = {x}', up

    def sub(self, scope):
        t, b, on, _ = self.linked(scope)
        inner = [(b, t)]
        more = f' and {self.cond(inner + scope, 1)}' if self.maybe(.5) else ''
        k = self.r.random()
        if k < .45: return f'{self.pick("", "not ")}exists (select {self.pick("1", "*")} from {t} {b} where {on}{more})'
        if k < .75:
            c, _ = self.text(scope, 0)
            d = self.col(inner, 'text')
            if d: return f'{c} {self.pick("in", "not in")} (select {d[0]} from {t} {b} where {self.pick(on, "1 = 1", self.cond(inner, 1))})'
        return f'{self.total(inner, t, b, on + more)} {self.pick("=", ">", "<", ">=")} {self.r.randint(0, 5)}'

    def total(self, inner, t, b, where):
        return f'(select {self.agg(inner, {b})} from {t} {b} where {where})'

    def agg(self, scope, safe):
        """A total. Only tables in `safe` are named in it when it would matter how often a row is there."""
        own = [s for s in scope if s[0] in safe]
        k = self.pick('*', '*', 'count', 'distinct', 'sum', 'sum', 'coalesce', 'min', 'max', 'avg', 'case', 'if')
        if k == '*': return 'count(*)'
        if k == 'count': return f'count({self.text(own, 0)[0]})'
        if k == 'distinct': return f'count(distinct {self.text(scope, 0)[0]})'
        if k == 'sum': return f'sum({self.num(own)})'
        if k == 'coalesce': return f'coalesce(sum({self.num(own)}), 0)'
        if k in ('min', 'max'):
            c = self.col(scope, self.pick('num', 'int', 'date', 'text'))
            return f'{k}({c[0] if c else self.num(scope)})'
        if k == 'avg': return f'avg({self.num(own, 0)} * 1.0)'
        if k == 'case': return f'sum(case when {self.cond(own, 1)} then {self.num(own, 0)} {self.pick("", "else 0")} end)'
        return f'count(case when {self.cond(own, 1)} then 1 end)'

    def value(self, scope):
        k = self.r.random()
        if k < .06 and not self.quiet: return self.over(scope)
        if k < .3: return self.num(scope)
        if k < .6: return self.text(scope)[0]
        if k < .7: return (self.col(scope, 'date') or self.text(scope))[0]
        if k < .75: return (self.col(scope, 'status') or self.text(scope))[0]
        if k < .85:
            t, b, on, _ = self.linked(scope)
            return self.total([(b, t)], t, b, on)
        if k < .92: return f'case when {self.cond(scope, 1)} then {self.text(scope, 0)[0]} {self.pick("", "else " + self.text(scope, 0)[0])} end'
        a, t = self.r.choice(scope)
        return f'{a}.{Q}{self.r.choice(list(KINDS[t]))}{Q}'

    def select(self):
        t = self.r.choice(['orders', 'orders', 'order_items', 'customers', 'products', 'payments'])
        a = self.alias(t)
        scope, text, left, wide = [(a, t)], f'{t} {a}', set(), False
        for _ in range(self.pick(0, 0, 1, 1, 2, 3)):
            if self.maybe(.06) and len(scope) == 1:
                b = self.alias(t)
                scope.append((b, t))
                text += f' join {t} {b} on {self.cond(scope, 1)}'
                continue
            u, b, on, up = self.linked(scope)
            if self.maybe(.4):
                text += f' left join {u} {b} on {on}'
                if not up and self.maybe(.3): text += f' and {self.cond([(b, u)], 0)}'
                left.add(b)
            else: text += f' {self.pick("", "inner ")}join {u} {b} on {on}'
            scope.append((b, u))
        where = [self.cond(scope if self.maybe(.4) else [s for s in scope if s[0] not in left]) for _ in range(self.pick(0, 1, 1, 2))]
        if left and self.maybe(.2):
            b, u = self.r.choice([s for s in scope if s[0] in left])
            where.append(f"{b}.{Q}{'line' if u == 'order_items' else 'sku' if u == 'products' else 'id'}{Q} is null")
        text += f' where {" and ".join(where)}' if where else ''
        k = self.r.random()
        if k < .45:
            items = [self.value(scope) for _ in range(self.r.randint(1, 4))]
            d = 'distinct ' if self.maybe(.15) else ''
            return f'select {d}{", ".join(f"{x} as c{i}" for i, x in enumerate(items))} from {text}', len(items)
        if k < .55:
            items = [self.agg(scope, {self.r.choice(scope)[0]}) for _ in range(self.r.randint(1, 3))]
            return f'select {", ".join(f"{x} as c{i}" for i, x in enumerate(items))} from {text}', len(items)
        by, more = [], []
        if self.maybe(.4):
            b, u = self.r.choice(scope[:2])
            if u in ('orders', 'customers', 'products', 'payments'):
                by = [f"{b}.{'sku' if u == 'products' else 'id'}"]
                more = [f'{b}.{Q}{self.r.choice(list(KINDS[u]))}{Q}'] if self.maybe(.5) else []
                if PG or MY: by += [m for m in more if m not in by]
        for _ in range(self.pick(1, 1, 2) if not by else 0):
            c = self.pick(self.text(scope, 0)[0], (self.col(scope, 'status') or self.text(scope, 0))[0], (self.col(scope, 'date') or self.text(scope, 0))[0])
            if c not in by and not c.startswith("'"): by.append(c)
        if not by: by = [f'{scope[0][0]}.{Q}{next(iter(KINDS[t]))}{Q}']
        safe = {self.r.choice(scope)[0]}
        items = by + [m for m in more if m not in by] + [self.agg(scope, safe) for _ in range(self.r.randint(0, 3))]
        having = f' having {self.agg(scope, safe)} {self.pick(">", "<=")} {self.r.randint(0, 6)}' if self.maybe(.25) else ''
        return f'select {", ".join(f"{x} as c{i}" for i, x in enumerate(items))} from {text} group by {", ".join(by)}{having}', len(items)

    def query(self):
        k = self.r.random()
        q, n = self.select()
        if k < .08:
            cs = ', '.join(f'x.c{i}' for i in range(n))
            return f'select {cs} from ({q}) x' if self.maybe(.5) else f'with x as ({q}) select {cs} from x', n, None
        if k < .14:
            t, a = self.pick(('customers', 'city'), ('products', 'name'), ('customers', 'name')), self.pick('union', 'union', 'intersect', 'except')
            return f'select {t[1]} as c0 from {t[0]} {a} select name as c0 from products', 1, None
        if k < .2:
            keys = ', '.join(f'c{i}{self.pick("", " desc")}' for i in range(n))
            page = f'limit {self.r.randint(0, 6)}{self.pick("", f" offset {self.r.randint(0, 9)}")}'
            return f'{q} order by {keys} {page}', n, None
        if k < .4:
            keys = self.r.sample(range(n), self.r.randint(1, n))
            down = [self.pick('', ' desc') for _ in keys]
            return f'{q} order by {", ".join(f"c{i}{d}" for i, d in zip(keys, down))}', n, [(i, bool(d)) for i, d in zip(keys, down)]
        return q, n, None


def plain(x):
    if x is None: return None
    if isinstance(x, bool): return D(int(x))
    if isinstance(x, float): return D(repr(round(x, 6))).normalize() + 0
    if isinstance(x, (int, D)): return D(x).normalize() + 0
    return str(x)


def number(x):
    try: return D(x)
    except (decimal.InvalidOperation, TypeError): return None


def near(a, b, zero):
    if a is None or b is None: return a is b or zero and number(a if b is None else b) == 0
    x, y = number(a), number(b)
    # MySQL's averages stop at five digits after the point.
    return abs(x - y) <= D('6e-6' if MY else '1e-6') * max(1, abs(y)) if x is not None and y is not None else str(a) == str(b)


def same(got, want, zero, order):
    """Whether they are the same rows. A sum of nothing may be 0 where a note says so."""
    if len(got) != len(want): return False
    show = lambda row: [('', 0 if zero else -1e99) if x is None else ('', round(float(number(x)), 4 if MY else 5)) if number(x) is not None else (str(x), 0) for x in row]
    if order and not all(near(a[i], b[i], zero) for a, b in zip(got, want) for i, _ in order): return False
    return all(near(a, b, zero) for x, y in zip(sorted(got, key=show), sorted(want, key=show)) for a, b in zip(x, y))


def lite(data):
    c = sqlite3.connect(':memory:')
    for t, rows in data.items():
        cols = COLUMNS[t].split()
        c.execute(f'create table {t}({", ".join(chr(34) + x + chr(34) for x in cols)})')
        c.executemany(f'insert into {t} values({",".join("?" * len(cols))})', [[float(x[k]) if isinstance(x[k], D) else str(x[k]) if isinstance(x[k], dt.date) else x[k] for k in cols] for x in rows])

    def ask(q):
        try: return [[plain(x) for x in row] for row in c.execute(q).fetchall()]
        except sqlite3.Error as e: return str(e)
    return ask


def server(folder, data):
    """Answers as JSON from the server's own client, all of a shop in one go."""
    os.environ['DATABASE'] = os.environ['SERVER']
    write(folder, data)
    del os.environ['DATABASE']
    name = f'test_{os.path.basename(folder)}'
    u = urllib.parse.urlparse(os.environ['SERVER'])

    def ask(q):
        if PG: cmd = ['psql', '-qXAt', os.environ['SERVER'], '-c', f'set search_path = {name}', '-c', f"select coalesce(json_agg(to_json(t)), '[]') from ({q}) t"]
        else: cmd = ['mysql', f'-h{u.hostname}', f'-P{u.port or 3306}', f'-u{u.username}', '--default-character-set=utf8mb4', '-N', '--xml', name, '-e', q]
        p = subprocess.run(cmd, text=True, capture_output=True, env=dict(os.environ, MYSQL_PWD=u.password or ''))
        if p.returncode: return p.stderr
        if PG: return [[plain(x) for x in row.values()] for row in json.loads(p.stdout, parse_float=D)]
        import xml.etree.ElementTree as X
        return [[None if f.get('{http://www.w3.org/2001/XMLSchema-instance}nil') else f.text or '' for f in row] for row in X.fromstring(p.stdout)] if p.stdout else []
    return ask


if __name__ == '__main__':
    count, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    r = random.Random(seed)
    shops, made = [seed * 100 + i + 1 for i in range(6)] + [0], []
    for _ in range(count): made.append((*Gen(r).query(), r.randrange(len(shops))))
    ts = rust([dict(sql=q, schema=SHOP, flavour=FROM, src=q, data='', params={}) for q, *_ in made])
    tally, why, bad = collections.Counter(), collections.Counter(), []
    with tempfile.TemporaryDirectory() as tmp:
        data = [shop(s) for s in shops]
        asks = [lite(d) if LITE else server(f'{tmp}/{s}', d) for s, d in zip(shops, data)]
        for s, d in zip(shops, data): write(f'{tmp}/{s}', d)
        jobs = []
        for (q, n, order, i), t in zip(made, ts):
            if 'error' in t:
                tally['refused'] += 1
                e = t['error']
                if "doesn't check" in e or 'panicked' in e: bad.append((q, e, '', ''))
                else: why[re.sub(r'`[^`]*`', '…', e, count=1)[:110]] += 1
            else: jobs.append((q, n, order, i, t['rows'][0]))
        with ThreadPoolExecutor(4) as ex: wants = list(ex.map(lambda j: asks[j[3]](j[0]), jobs)) if not LITE else [asks[j[3]](j[0]) for j in jobs]
        gots = rust([dict(src=SHOP + j[4]['text'], data=f'{tmp}/{shops[j[3]]}', params={}) for j in jobs])
        for (q, n, order, i, t), want, got in zip(jobs, wants, gots):
            if isinstance(want, str): tally['not SQL here'] += 1; why['database: ' + want[:90]] += 1; continue
            if 'error' in got: bad.append((q, t['text'], got['error'], '')); continue
            rows = [[plain(x[f'c{k}']) for k in range(n)] for x in got['rows']]
            zero = any('sum` of nothing' in x for x in t['notes'])
            if zero or any('sorts in the order of its cases' in x for x in t['notes']): order = None
            # Where a sum of nothing is 0 here and NULL there, DISTINCT can keep one row for two.
            if zero and re.search(r'\bdistinct\b|\bunion\b', q):
                rows, want = ([list(y) for y in {tuple('0' if v is None else str(v) for v in x) for x in side}] for side in (rows, want))
            if same(rows, want, zero, order): tally['same'] += 1; tally['same, with rows'] += bool(want)
            # `status` is an enum here, and a sum of nothing 0, so a page of rows sorted by them holds others.
            elif ' limit ' in q and any('sorts in the order of its cases' in x or 'sum` of nothing' in x for x in t['notes']): tally['another page'] += 1
            elif MY and any('differ in capitals' in x or 'characters\' numbers' in x for x in t['notes']): tally['differs as noted'] += 1
            else: bad.append((q, t['text'], *([x for x in a if x not in b][:6] or f'{len(a)} rows' for a, b in ((rows, want), (want, rows)))))
    for b in bad[:int(os.environ.get('SHOW', 5))]: print('WRONG', *b, sep='\n  ', end='\n\n')
    if os.environ.get('WHY'): print(*(f'{n:5} {w}' for w, n in why.most_common(25)), sep='\n')
    print(f'{count} queries: {dict(tally)}, {len(bad)} wrong, {time.time() - t0:.0f} s')
    sys.exit(bool(bad))
