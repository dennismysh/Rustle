"""Totals that would count a stored number twice: does Rust refuse all of them?

Random queries over four small tables that refer to each other, with numbers copied around by references, records,
groups, `distinct` and nested queries, and one `sum` at the end. The simulator knows when a sum adds the same stored
number twice. Rust must not accept such a query, and its other answers must be the same.
A value taken from a nested query with `first` belongs to its row by the spec, so FIRST=1, which adds those, finds some.
usage: twice.py [queries] [first seed]"""
import re, tempfile
from common import *

SCHEMA = '''table a { key id: Id  score: Int  bs: many b via a }
table p { key id: Id  stock: Int  cs: many c via p }
table b { key id: Id  a: a  fee: Int  cs: many c via b }
table c { key id: Id  b: b  p: p  qty: Int }
'''
NUM = 'num'
TABLES = dict(a=dict(id=('ref', 'a'), score=NUM, bs=('many', 'b')), p=dict(id=('ref', 'p'), stock=NUM, cs=('many', 'c')),
              b=dict(id=('ref', 'b'), a=('ref', 'a'), fee=NUM, cs=('many', 'c')),
              c=dict(id=('ref', 'c'), b=('ref', 'b'), p=('ref', 'p'), qty=NUM))


class Gen:
    def __init__(s, seed): s.r, s.n = random.Random(seed), 0

    def name(s):
        s.n += 1
        return f'x{s.n}'

    def paths(s, row, before='', depth=2):
        """what can be read from a row: numbers, references, sets and records"""
        for n, kind in row.items():
            path = 'this.' + n if not before and n in TABLES else before + n
            yield path, kind
            if depth and kind[0] == 'ref' and n != 'id':
                yield from s.paths({f: k for f, k in TABLES[kind[1]].items() if f != 'id'}, path + '.', depth - 1)
            if depth and kind[0] == 'rec': yield from s.paths(kind[1], path + '.', depth - 1)

    def pick(s, row, want):
        found = [x for x in s.paths(row) if x[1] == want or x[1][0] == want]
        return s.r.choice(found) if found else None

    def pipe(s, source, table, depth):
        """a query, and what its rows hold"""
        r, row, out = s.r, dict(TABLES[table]), [source]
        for _ in range(r.randint(0, 3) + (depth > 1)):
            k, n = r.random(), s.name()
            num, ref = s.pick(row, NUM), s.pick(row, 'ref')
            if k < .15 and num:
                out.append(f'with {n} = {num[0]}')
                row[n] = NUM
            elif k < .3 and num:
                one, two = num[0], s.pick(row, NUM)[0]
                both = f'{{ u: {one}, v: {two} }}'
                out.append(f'with {n} = ' + r.choice([both] * 3 + [f'(if 1 == 1 then {both} else {{ u: {two}, v: 0 }})', f'(some({both}) ?? {{ u: 0, v: 0 }})']))
                row[n] = ('rec', dict(u=NUM, v=NUM))
            elif k < .4 and ref:
                out.append(f'with {n} = {ref[0]}')
                row[n] = ref[1]
            elif .4 <= k < .6 and ref:
                out.append(f'group {ref[0]} as {n}')
                row, old = {n: ref[1]}, row
                if r.random() < .5:
                    y = s.name()
                    out.append(f'flatten rows as {y}')
                    row[y] = ('rec', old)
            elif .6 <= k < .75:
                some = [(s.name(), x) for x in (s.pick(row, r.choice([NUM, 'ref', 'rec'])) for _ in range(r.randint(1, 3))) if x]
                if some:
                    out.append('select { ' + ', '.join(f'{f}: {x[0]}' for f, x in some) + ' }')
                    row = {f: x[1] for f, x in some}
                    if r.random() < .7: out.append('distinct')
            elif k >= .75 and depth:
                many = s.pick(row, 'many')
                if r.random() < .2 or not many: many = ('db.' + (t := r.choice('abcp')), ('many', t))
                q, inner = s.pipe(many[0], many[1][1], depth - 1)
                if 'FIRST' in os.environ and r.random() < .15: q += ' | sort 1 | first'
                out.append(f'flatten ({q}) as {n}')
                row[n] = ('rec', inner)
            if r.random() < .05: out.append('distinct')
        return ' | '.join(out), row

    def query(s):
        while True:
            t = s.r.choice('abcp')
            q, row = s.pipe(t, t, 2)
            if num := s.pick(row, NUM): return f'{q} | sum({num[0]})'


def small(seed):
    """so few rows that most are referred to several times"""
    r = random.Random(seed)
    return dict(a=[dict(id=i + 1, score=100 + i) for i in range(3)], p=[dict(id=i + 1, stock=10 + i) for i in range(3)],
                b=[dict(id=i + 1, a=r.randint(1, 2), fee=1000 + i) for i in range(5)],
                c=[dict(id=i + 1, b=r.randint(1, 4), p=r.randint(1, 2), qty=10000 + i) for i in range(9)])


if __name__ == '__main__':
    N, first = (int(x) for x in (sys.argv[1:] + ['2000', '1'][len(sys.argv) - 1:]))
    tmp, data = tempfile.mkdtemp(), [small(i) for i in range(3)]
    for i, x in enumerate(data): write(f'{tmp}/{i}', x, dict(a='id score', b='id a fee', c='id b p qty', p='id stock'))
    sim.CELLS[0] = True
    jobs, want = [], []
    for seed in range(first, first + N):
        q = Gen(seed).query()
        sim.TWICE.clear()
        try: answer = sim.Program(SCHEMA + q).run(data[seed % 3])
        except sim.RustleError: answer = None
        jobs.append(dict(src=SCHEMA + q, data=f'{tmp}/{seed % 3}', params={}))
        want.append((q, answer, bool(sim.TWICE)))
    count, bad = collections.Counter(), []
    for (q, answer, twice), got in zip(want, rust(jobs)):
        error = got.get('error')
        if answer is None: kind = 'refused by both' if error else 'WRONGLY ACCEPTED'
        elif error: kind = ('refused, adds a number twice' if twice else 'refused, though not twice here') if 'more than once' in error else 'WRONGLY REFUSED: ' + error
        elif twice: kind = 'COUNTS TWICE'
        else: kind = 'same answer' if got['rows'][0]['value'] == answer else 'DIFFERENT'
        count[kind.split(':')[0]] += 1
        if kind[1].isupper(): bad.append((len(q), q, kind, answer, got))
    print(dict(count))
    for _, *b in sorted(bad, key=lambda x: x[0])[:5]: print(*b, sep='\n  ')
    sys.exit(bool(bad))
