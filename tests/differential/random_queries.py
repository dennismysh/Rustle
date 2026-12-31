"""Random typed queries on random shops: the Rust build against the simulator.

A program the simulator stops for overflow may still give an answer in Rust, because the spec lets the engine
skip work nobody needs. The other way round is a bug.

Checks that both accept or reject the same programs, and both give the same
answer of the same type. With RULES=1, Rust gets every row and rules that hide some of them, while the simulator gets a
shop without those rows. With MATCH=1, the queries are ones that look up rows of one table for each row of another by
comparing fields. usage: random_queries.py [queries] [first seed]"""
import tempfile, time
from common import *

FIELDS = {
    'customers': [('id', 'cust'), ('name', 'text'), ('email', 'text?'), ('city', 'text?')],
    'products': [('sku', 'prod'), ('name', 'text'), ('category', 'text')],
    'orders': [('id', 'ord'), ('customer', 'cust?'), ('placed', 'date'), ('status', 'status'), ('customer?.name', 'text?'), ('customer?.city', 'text?')],
    'order_items': [('line', 'int'), ('qty', 'int'), ('price', 'dec'), ('product', 'prod'), ('order', 'ord'), ('product.category', 'text'),
                    ('order.status', 'status'), ('order.placed', 'date'), ('order.customer?.city', 'text?'), ('order.customer', 'cust?')],
    'payments': [('id', 'pay'), ('amount', 'dec'), ('order', 'ord'), ('order.status', 'status')],
}
MANY = {'customers': [('orders', 'orders')], 'products': [('items', 'order_items')],
        'orders': [('items', 'order_items'), ('payments', 'payments')], 'order_items': [], 'payments': []}
FAR = {'order_items': [('order.items', 'order_items'), ('product.items', 'order_items'), ('order.payments', 'payments')],
       'payments': [('order.items', 'order_items')]}
LIT = dict(int=['1', '2', '3'], dec=['2.5', '1.00', '9.99'], text=['"Coffee"', '"Ann"', '"Durham"', '"Mug"'],
           date=['@2025-12-01', '@2026-01-15'], status=STATUS, bool=['true', 'false'])


class Gen:
    def __init__(s, seed):
        s.r, s.n = random.Random(seed), 0

    def name(s, p='x'):
        s.n += 1
        return f'{p}{s.n}'

    def pick(s, row, t):
        """a field of type t from the current row, or one further out"""
        here = [n for n, u in row['f'] if u == t]
        outer = [f'{r["as"]}.{n}' for r in row['outer'] for n, u in r['f'] if u == t]
        if outer and (not here or s.r.random() < .3): return s.r.choice(outer)
        return s.r.choice(here) if here else None

    def expr(s, row, t, d):
        r = s.r
        k = r.random()
        if t == 'bool': return s.cond(row, d)
        if t.endswith('?'):
            f = s.pick(row, t)
            if f and k < .6: return f
            if k < .7: return 'none'
            b = t[:-1]
            if b in LIT:
                if k < .8 and d > 0 and b in ('int', 'dec'):
                    q = s.coll(row, d - 1, b)
                    if q: return f'({q[0]} | {r.choice(["min", "max"] if b == "int" else ["min", "max", "avg"])}({s.often(s.expr(q[1], b, 0))}))'
                if k < .9 and d > 0 and b == 'dec':
                    return s.quotient(row, d)
                return f'some({s.expr(row, b, d)})'
            f = s.pick(row, b)
            return f'some({f})' if f else 'none'
        if t == 'dec' and d > 0 and r.random() < .2:
            q = s.coll(row, d - 1, 'dec') if r.random() < .5 else None
            e = f'({q[0]} | avg({s.often(s.expr(q[1], "dec", 0))}))' if q else s.quotient(row, d)
            return f'({e} ?? {s.expr(row, "dec", 0)})'
        f = s.pick(row, t)
        if f and k < .45: return f
        if t in ('int', 'dec') and k < .6 and d > 0:
            return f'({s.expr(row, t, d - 1)} {r.choice("+-*")} {s.expr(row, t if r.random() < .7 else "int", d - 1)})'
        if t in ('int', 'dec') and k < .8 and d > 0:
            q = s.coll(row, d - 1, t)
            if q: return f'({q[0]} | {"count" if t == "int" and r.random() < .5 else "sum(" + s.often(s.expr(q[1], t, 0)) + ")"})'
        if t in LIT and k < .9 and d > 0:
            o = s.expr(row, t + '?', d - 1)
            if o != 'none': return f'({o} ?? {s.expr(row, t, 0)})'
        if t in LIT and k < .95 and d > 0:
            return f'(if {s.cond(row, d - 1)} then {s.expr(row, t, 0)} else {s.expr(row, t, d - 1)})'
        if t == 'date' and f and k < .97: return r.choice([f'month({f})', f'{f} + {r.randint(1, 40)}.days'])
        return f or r.choice(LIT.get(t, ['none']))

    def often(s, e):
        """a number to add up, usually allowed to repeat, so that most queries run"""
        return f'repeated({e})' if s.r.random() < .8 else e

    def quotient(s, row, d):
        a, b = (s.expr(row, s.r.choice(['int', 'dec']), d - 1) for _ in 'ab')
        return f'({a} / {b})' if s.r.random() < .5 else f'divide({a}, {b}, {s.r.choice([0, 2, 11, 20, 30])})'

    def cond(s, row, d):
        r = s.r
        k = r.random()
        if d > 0 and k < .2: return f'({s.cond(row, d - 1)} {r.choice(["&&", "||"])} {s.cond(row, d - 1)})'
        if d > 0 and k < .25: return f'!({s.cond(row, d - 1)})'
        if d > 0 and k < .45:
            q = s.coll(row, d - 1)
            if q: return f'({q[0]} | {r.choice(["empty", "any(" + s.cond(q[1], 0) + ")", "all(" + s.cond(q[1], 0) + ")"])})'
        if k < .55:
            f = s.pick(row, r.choice(['text?', 'cust?']))
            if f: return f'({f} is {r.choice(["some", "none"])})'
        if d > 0 and k < .62:
            f = s.pick(row, 'status')
            if f: return f'(match {f} {{ Paid, Shipped => {s.cond(row, d - 1)}, Placed, Cancelled => {s.cond(row, d - 1)} }})'
        if k < .72:
            f, g = s.pick(row, 'text?'), s.pick(row, 'text?')
            if f: return f'({f} {r.choice(["==", "!="])} {g if r.random() < .5 else "some(" + r.choice(LIT["text"]) + ")"})'
        if k < .78 and d > 0:
            f = s.pick(row, 'text')
            if f: return f'({r.choice(["contains", "starts_with", "ends_with"])}({f}, "a") || lower({f}) == "mug")'
        t = r.choice(['int', 'dec', 'text', 'date', 'status', 'int', 'dec'])
        return f'({s.expr(row, t, d)} {r.choice(["==", "!=", "<", ">", "<=", ">="])} {s.expr(row, t, max(0, d - 1))})'

    def row(s, table, outer, alias):
        f = [(n, t) for n, t in FIELDS[table]]
        return dict(f=f, outer=outer['outer'] + ([outer] if outer and outer['as'] else []) if outer else [], **{'as': alias}, table=table)

    def coll(s, row, d, need=None):
        """a pipeline over rows, and what its rows look like"""
        r = s.r
        src = []
        if row and row.get('table'):
            src = [('this.' + n, t) for n, t in MANY[row['table']]] + FAR.get(row['table'], [])
        if row and 'rows' in row: src = [('rows', row['rows'])] * 2
        if not src or r.random() < .15: src = [(('db.' if row else '') + t, t) for t in FIELDS]
        good = [x for x in src if need in (None, 'int') or any(u == need for _, u in FIELDS[x[1]])]
        if not good: return None
        q, table = r.choice(good)
        alias = s.name('r')
        me = s.row(table, row, alias)
        out = [f'{q} as {alias}']
        for _ in range(r.choice([0, 0, 1, 1, 2])):
            k = r.random()
            if k < .5: out.append(f'where {s.cond(me, d)}')
            elif k < .7:
                n, t = s.name('w'), r.choice(['int', 'dec', 'text', 'text?', 'bool', 'int?'])
                e = s.expr(me, t, d)
                if e == 'none': continue
                out.append(f'with {n} = {e}')
                me['f'].append((n, t))
            elif k < .8:
                g = s.r.choice([x for x in FIELDS[table] if x[1] in ('text?', 'cust?')] or [None])
                if g:
                    n = s.name('o')
                    out.append(f'flatten {g[0]} as {n}')
                    me['f'].append((n, g[1][:-1]))
            elif k < .92 and MANY[table]:
                m, t2 = r.choice(MANY[table])
                n = s.name('i')
                inner = s.row(t2, me, None)
                out.append(f'flatten (this.{m} | where {s.cond(inner, 0)}) as {n}' if r.random() < .5 else f'flatten this.{m} as {n}')
                me['f'] += [(f'{n}.{x}', u) for x, u in FIELDS[t2]]
        # The alias keeps the type the row started with, so inner pipelines only see those fields.
        return ' | '.join(out), dict(me, f=list(me['f']))

    def totals(s, row, out, new):
        """a few totals over the same rows, which Rustle computes together"""
        r, q = s.r, s.coll(row, 0)
        if not q: return
        src, table = q[0].split(' | ')[0].rsplit(' as ', 1)[0], q[1]['table']
        for _ in range(r.randint(2, 4)):
            n, me = s.name('m'), s.row(table, row, s.name('r'))
            text = f'{src} as {me["as"]}'
            for _ in range(r.choice([0, 0, 1, 1, 2])): text += f' | where {s.cond(me, r.randint(0, 1))}'
            a, t = r.choice(['count', 'sum', 'avg', 'min', 'max']), r.choice(['int', 'dec'])
            out.append(f'{n}: ({text} | {a}{"" if a == "count" else "(" + s.often(s.expr(me, t, 1)) + ")"})')
            new.append((n, 'int' if a == 'count' else t if a == 'sum' else 'dec?' if a == 'avg' else t + '?'))

    def fields(s, row, d):
        out, new = [], []
        if row and s.r.random() < .2: s.totals(row, out, new)
        for _ in range(s.r.randint(1, 3)):
            n = s.name('c')
            k = s.r.random()
            if d > 0 and k < .3:
                q = s.coll(row, d - 1)
                if q:
                    out.append(f'{n}: {s.finish(q, d - 1)}')
                    continue
            t = s.r.choice(['int', 'dec', 'text', 'text?', 'date', 'status', 'bool', 'int?', 'dec?', 'cust?'])
            e = s.expr(row, t, d)
            if e == 'none': continue
            out.append(f'{n}: {e}')
            new.append((n, t))
        keys = [x for x in row['f'] if x[1] in ('cust', 'ord', 'prod', 'pay') and '.' not in x[0]]
        if keys and s.r.random() < .6:
            n = s.name('k')
            x = s.r.choice(keys)
            out.append(f'{n}: {x[0]}')
            new.append((n, x[1]))
        if not out: return 'c0: 1', [('c0', 'int')]
        return ', '.join(out), new

    def finish(s, q, d):
        """turns a pipeline into a value: a set, a list, or one row"""
        (text, row), r = q, s.r
        k = r.random()
        if k < .2 and row['f']:
            n = s.name('g')
            far = [x for x in row['f'] if '.' in x[0]]
            key = r.choice(far if far and r.random() < .5 else [x for x in row['f'] if '.' not in x[0]] or [('1 + 1', 'int')])
            text += f' | group {key[0]} as {n}'
            if r.random() < .3: return text
            row = dict(f=[(n, key[1])], outer=row['outer'], rows=row['table'], **{'as': None})
            a, new = s.fields(row, d)
            text += f' | select {{ {n}, {a} }}'
            row = dict(f=[(n, key[1])] + new, outer=row['outer'], **{'as': None})
        elif k < .7:
            a, new = s.fields(row, d)
            text += f' | select {{ {a} }}'
            row = dict(f=new, outer=row['outer'], **{'as': None})
        plain = [x for x in row['f'] if '.' not in x[0] or 'table' in row]
        if plain and r.random() < .4:
            ks = r.sample(plain, min(len(plain), r.randint(1, 2)))
            text += ' | sort ' + ', '.join(f'{n}{r.choice(["", " desc"])}' for n, _ in ks)
            k = r.random()
            if k < .35: text += f' | take {r.randint(0, 4)}'
            elif k < .5: text += ' | first'
            elif k < .65: text += f' | lag as {s.name("p")}'
            elif k < .8:
                num = [n for n, t in plain if t in ('int', 'dec')]
                if num: text += f' | scan {s.name("t")} = 0 then {{}} + {s.often(r.choice(num))}'.replace('{}', f't{s.n}')
        elif r.random() < .1:
            text += ' | distinct | count'
        return text


# Nobody says what `nowhere` is, so it is missing.
ASKING = 'asking user { city: Text?  order: orders?  nowhere: Text? }\n'
# Each has the rules, and the same tests in Python on a row and the whole shop.
RULES = [
    ('orders visible where status != Cancelled\n', dict(orders=lambda x, d: x['status'] != 'Cancelled')),
    ('customers visible where city == user.city\n', dict(customers=lambda x, d: x['city'] == 'Durham')),
    ('customers visible where city is some\n'
     'orders visible where placed > @2025-11-15 && (customer is none || customer?.city == user.city)\n',
     dict(customers=lambda x, d: x['city'] is not None,
          orders=lambda x, d: x['placed'] > dt.date(2025, 11, 15) and (x['customer'] is None or owner(x, d)['city'] == 'Durham'))),
    ('products visible where !starts_with(category, "Te")\n', dict(products=lambda x, d: x['category'] != 'Tea')),
    ('fn big(o: orders) = (o.items | count) > 1\norders visible where big(this)\npayments visible where amount > 2\n',
     dict(orders=lambda x, d: sum(i['order'] == x['id'] for i in d['order_items']) > 1, payments=lambda x, d: x['amount'] > 2)),
    ('customers visible where (this.orders | any(status == Paid))\norder_items visible where order.status == Paid\n',
     dict(customers=lambda x, d: any(o['customer'] == x['id'] and o['status'] == 'Paid' for o in d['orders']),
          order_items=lambda x, d: next(o for o in d['orders'] if o['id'] == x['order'])['status'] == 'Paid')),
    ('orders visible where some(id) == user.order\n', dict(orders=lambda x, d: x['id'] == 3)),
    ('let mine = orders | where status == Shipped | select { id }\norders visible where { id } in mine\n',
     dict(orders=lambda x, d: x['status'] == 'Shipped')),
    ('customers visible where city == user.nowhere || email == user.nowhere || (this.orders | count) > 1\n',
     dict(customers=lambda x, d: sum(o['customer'] == x['id'] for o in d['orders']) > 1)),
    ('let same = customers as c | where c.city == user.nowhere | select { c.id }\n'
     'customers visible where !({ id } in same) && !(email == user.nowhere)\n'
     'orders visible where { c: customer?.city } in (db.customers | select { c: city })\n',
     dict(customers=lambda x, d: x['city'] is not None and x['email'] is not None,
          orders=lambda x, d: x['customer'] is not None and owner(x, d)['city'] is not None)),
]


def owner(o, d):
    return next(c for c in d['customers'] if c['id'] == o['customer'])


def hide(d, tests):
    """The shop that the rules leave: rows that need a hidden row go too, and optional references to one become none."""
    out = {t: [dict(x) for x in rows if t not in tests or tests[t](x, d)] for t, rows in d.items()}
    ids = lambda t, k='id': {x[k] for x in out[t]}
    for t in ('order_items', 'payments'): out[t] = [x for x in out[t] if x['order'] in ids('orders')]
    out['order_items'] = [x for x in out['order_items'] if x['product'] in ids('products', 'sku')]
    for o in out['orders']:
        if o['customer'] not in ids('customers'): o['customer'] = None
    return out


def program(seed):
    g = Gen(seed)
    if g.r.random() < .1:
        a, b = g.coll(None, 1), g.coll(None, 1)
        f, new = g.fields(a[1], 1)
        cut = a[0].split(' | ')
        w = g.cond(dict(a[1], f=FIELDS[a[1]['table']], outer=[]), 1)
        return f'{a[0]} | select {{ {f} }} | {g.r.choice(["union", "minus", "intersect"])} ({cut[0]} | where {w} {"".join(" | " + x for x in cut[1:])} | select {{ {f} }})'
    return g.finish(g.coll(None, 2), 2)


class Match:
    """Queries that match rows by comparing their fields, rather than by a reference."""
    def __init__(s, seed):
        s.r, s.n = random.Random(seed), 0

    def name(s):
        s.n += 1
        return f'm{s.n}'

    def pick(s, outer, table, ops):
        pairs = [(f, o, g) for f, t in FIELDS[table] for o, of in outer for g, u in FIELDS[of] if t == u and (f in ('sku', 'product')) == (g in ('sku', 'product'))]
        if not pairs: return ('1', '==', '1')
        f, o, g = s.r.choice([p for p in pairs if ops == ['=='] or not p[0].endswith('?')] or pairs)
        t = dict(FIELDS[table])[f]
        op = s.r.choice(ops if t in ('int', 'dec', 'date', 'text') else [x for x in ops if x in ('==', '!=')] or ['=='])
        return (f, op, f'{o}.{g}') if s.r.random() < .6 or op not in ('==', '!=') else (f'{o}.{g}', op, f)

    def own(s, table, of=''):
        fields = [(f, t) for f, t in FIELDS[table] if t in LIT and '?' not in t and f != 'product']
        if not fields: return 'true'
        f, t = s.r.choice(fields)
        f = of + f
        if t == 'int' and s.r.random() < .3: return f'{f} * {s.r.choice(["2", "9223372036854775807"])} > 1'
        return f'{f} {s.r.choice(["==", "!="] + (["<", ">="] if t != "status" else []))} {s.r.choice(LIT[t])}'

    def tests(s, outer, table, depth):
        out = [' '.join(s.pick(outer, table, ['==']))]
        if s.r.random() < .3: out.append(' '.join(s.pick(outer, table, ['=='])))
        if s.r.random() < .5: out.append(' '.join(s.pick(outer, table, ['!=', '<', '>=', '>', '<='])))
        if s.r.random() < .5: out.append(s.own(table))
        if s.r.random() < .15: out = out[1:] or out
        if depth and s.r.random() < .3: out.append(s.test(outer, depth - 1))
        s.r.shuffle(out)
        return out

    def rows(s, outer, depth):
        table, v = s.r.choice(list(FIELDS)), s.name()
        tests = s.tests(outer, table, depth)
        cut = s.r.randint(1, len(tests))
        q = f'db.{table} as {v} | where {" && ".join(tests[:cut])}' + (f' | where {" && ".join(tests[cut:])}' if tests[cut:] else '')
        if depth and s.r.random() < .3: q += f' | where {s.test(outer + [(v, table)], depth - 1)}'
        return table, v, q

    def test(s, outer, depth):
        table, v, q = s.rows(outer, depth)
        k = s.r.random()
        if k < .35: t = f'({q} | empty)'
        elif k < .5: t = f'({q} | any({" ".join(s.pick(outer, table, ["==", "!=", "<", ">"]))}))'
        elif k < .65: t = f'({q} | any({s.own(table)}))'
        elif k < .8: t = f'({q} | all({s.own(table)}))'
        else: t = f'({q} | all({" ".join(s.pick(outer, table, ["==", "!=", "<"]))}))'
        if s.r.random() < .4: t = '!' + t
        return t if s.r.random() < .8 else f'({t} || {s.own(outer[-1][1], outer[-1][0] + ".")})'

    def total(s, outer, depth):
        table, v, q = s.rows(outer, depth)
        nums = [f for f, t in FIELDS[table] if t in ('int', 'dec')]
        if not nums or s.r.random() < .3: return f'({q} | count)'
        return f'({q} | {s.r.choice(["sum", "min", "max", "avg"])}({s.r.choice(nums)}))'

    def program(s):
        table, k = s.r.choice(list(FIELDS)), s.r.random()
        key = {'customers': 'id', 'products': 'sku', 'orders': 'id', 'order_items': 'order, line', 'payments': 'id'}[table]
        q = f'{table} as o'
        if s.r.random() < .7: q += f' | where {s.test([("o", table)], 1)}'
        if k < .35:
            return q + f' | select {{ {key}, a: {s.total([("o", table)], 1)}, b: {s.total([("o", table)], 0)} }}'
        if k < .5:
            inner, v, rows = s.rows([('o', table)], 1)
            f = s.r.choice([f for f, t in FIELDS[inner] if '.' not in f])
            return q + f' | select {{ {key}, some: {rows} | select {{ x: {f} }} }}'
        if k < .7:
            inner, v, rows = s.rows([('o', table)], 1)
            f = s.r.choice([f for f, t in FIELDS[inner] if '.' not in f])
            return q + f' | flatten ({rows}) as inner | select {{ {key}, x: inner.{f} }}'
        f = s.r.choice([f for f, t in FIELDS[table] if '.' not in f])
        q += f' | group {f} as g'
        nums = [n for n, t in FIELDS[table] if t in ('int', 'dec')]
        total = lambda: f'(rows | {s.r.choice(["sum", "min", "max"])}({s.r.choice(nums)}))' if nums and s.r.random() < .6 else '(rows | count)'
        some = lambda: f'(rows | where {s.own(table)} | count)'
        if s.r.random() < .5: q += f' | where {some()} > {s.r.randint(0, 2)}'
        if s.r.random() < .3: q += f' | where (rows as w | any({s.own(table)}))'
        return q + f' | select {{ g, a: {total()}, b: {some()}, c: (rows as w | where {s.test([("w", table)], 0)} | count), d: {total()} }}'


if __name__ == '__main__':
    if 'MATCH' in os.environ: program = lambda seed: Match(seed).program()
    n, base = int(sys.argv[1]) if len(sys.argv) > 1 else 2000, int(sys.argv[2]) if len(sys.argv) > 2 else 0
    t0, tally, seen = time.time(), collections.Counter(), collections.Counter()
    with tempfile.TemporaryDirectory() as tmp:
        shops = 25
        data = [shop(s, s % 3 > 0) for s in range(shops)]
        for i, x in enumerate(data): write(f'{tmp}/{i}', x)
        rules, who = [''] * shops, {}
        if 'RULES' in os.environ:
            who = dict(asking={'user.city': 'Durham', 'user.order': '3'})
            rules = [ASKING + RULES[i % len(RULES)][0] for i in range(shops)]
            data = [hide(x, RULES[i % len(RULES)][1]) for i, x in enumerate(data)]
        jobs, want, twice = [], [], []
        sim.CELLS[0] = True
        for seed in range(base, base + n):
            q, i = program(seed), seed % shops
            sim.TIES.clear(), sim.TWICE.clear()
            try:
                p = sim.Program(SHOP + q)
                a = from_sim(p.run(p.load(data[i])), p.type)
                want.append((q, i, p.type, a, 'tie' if sim.TIES else None))
            except sim.Overflow: want.append((q, i, p.type, None, 'overflow'))
            except sim.RustleError as e: want.append((q, i, None, None, f'{type(e).__name__}: {e}'))
            jobs.append(dict(src=SHOP + rules[i] + q, data=f'{tmp}/{i}', params={}, **who))
            twice.append(bool(sim.TWICE))
        t1 = time.time()
        for r, (q, i, t, a, e), two in zip(rust(jobs), want, twice):
            err = r.get('error', '')
            if 'more than once' in err: kind = f'double counting refused, and {"seen" if two else "not seen"} in this shop' if not (e and t is None) else 'both reject'
            elif two and not e: kind = 'DOUBLE COUNTING MISSED'
            elif e == 'overflow': kind = 'both overflow' if err.startswith('overflow') else err[:90] if err.startswith('not supported') else 'ERROR: ' + err[:90] if err else 'overflow avoided'
            elif e and e != 'tie': kind = 'both reject' if err.startswith(('type', 'syntax')) else 'ONLY SIMULATOR REJECTS: ' + e[:70]
            elif err.startswith('not supported'): kind = err[:90]
            elif err.startswith('overflow'): kind = 'OVERFLOW ONLY IN RUST'
            elif err: kind = 'ERROR: ' + ' '.join(err.split())[:110]
            else:
                b = from_json(r['rows'], t, True)
                kind = 'same answer' if a == b else 'order of rows that only a nested set tells apart' if e else 'DIFFERENT ANSWER'
            tally[kind] += 1
            if kind.split(':')[0].isupper() and seen[kind[:40]] < 2:
                seen[kind[:40]] += 1
                print(f'--- {kind}\nshop {i}: {rules[i]}{q}\n  {err[:700]}')
                if kind == 'DIFFERENT ANSWER': print(f'  simulator {str(a)[:400]}\n  rust      {str(from_json(r["rows"], t, True))[:400]}')
    print(f'simulator {t1 - t0:.0f}s, rust {time.time() - t1:.0f}s')
    for k, v in tally.most_common(): print(f'{v:6} {k}')
    sys.exit(any(k.split(':')[0].isupper() for k in tally))
