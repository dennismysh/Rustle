"""The rows behind a number, on random shops: they have to be the rows that the simulator finds when the total is taken
off the end of the query, and what each gave has to add up to the number."""
import tempfile, time
from common import *
from metrics import TESTS

TOTALS = ['count', 'sum(total(this))', 'sum(items | sum(qty))', 'max(placed)', 'min(total(this))', 'avg(total(this))',
          'any(status == Paid)', 'all(customer is some)', 'empty']
# The query, the field to ask about, and the fields that say which row it is in.
PLACES = [('(orders | group month(placed) as k) as g | select {{ k, x: g.rows {} }}', 'x', ['k']),
          ('(orders | group status) as g | select {{ status, x: g.rows {} }} | sort x, status | take 3', 'x', ['status']),
          ('customers as c | select {{ id, x: c.orders {} }}', 'x', ['id']),
          ('customers as c | with t = (c.orders {}) | where name != "Bo" | select {{ who: id, x: t }}', 'x', ['who']),
          ('customers as c | select {{ id, x: (if c.city is some then (c.orders {}) else (c.orders {})) }}', 'x', ['id']),
          ('customers as c | select {{ id, in: {{ x: c.orders {} }} }}', 'in.x', ['id']),
          ('customers as c | select {{ id, ms: (c.orders | group month(placed) as k) as g | select {{ k, x: g.rows {} }} }}', 'ms.x', ['id', 'ms.k']),
          ('customers | group city | select {{ city, cs: rows as c | select {{ id, x: c.orders {} }} }} | flatten cs as z', 'z.x', ['z.id']),
          ('{{ x: orders {} }}', 'x', []),
          ('orders {}', None, [])]


def tree(v):
    """from_sim gives records as sorted pairs"""
    if isinstance(v, tuple): return {n: tree(x) for n, x in v}
    return [tree(x) for x in v] if isinstance(v, list) else v


def places(v, field, keys, at=()):
    """every place where the field stands, with the values of the keys that lead to it"""
    if isinstance(v, list): return [p for x in v for p in places(x, field, keys, at)]
    head, *rest = field
    here = {k[0]: v[k[0]] for k in keys if len(k) == 1}
    down = [k[1:] for k in keys if len(k) > 1 and k[0] == head]
    at = [*at, *here.values()]
    if not rest: return [(at, v[head])]
    if len(keys) == 1 and down and isinstance(v[head], dict): return [([v[head][down[0][0]]], v[head][rest[0]])]
    return places(v[head], rest, down, at)


def adds_up(total, value, v):
    if total == 'count' or total == 'empty': return True
    if total == 'sum': return sum(v) == value
    if total == 'any': return any(v) == value
    if total == 'all': return all(v) == value
    if not v: return value is None
    if total == 'avg': return (D(sum(v)) / len(v)).quantize(D(1).scaleb(-12), decimal.ROUND_HALF_EVEN) == value
    return (max if total == 'max' else min)(v) == value and v[0] == value


def text(v):
    return 'none' if v is None else str(v)


if __name__ == '__main__':
    n, seed = [int(x) for x in sys.argv[1:]] + [400, 7][len(sys.argv) - 1:]
    t0, r = time.time(), random.Random(seed)
    with tempfile.TemporaryDirectory() as tmp:
        shops = 20
        data = [shop(i) for i in range(shops)]
        for i in range(shops): write(f'{tmp}/{i}', data[i])

        def answer(src, i):
            p = sim.Program(SHOP + src)
            v = tree(from_sim(p.run(p.load(data[i])), p.type))
            return v if field else {'value': v}
        jobs, want = [], []
        while len(jobs) < n:
            i, (place, field, keys), total = r.randrange(shops), r.choice(PLACES), r.choice(TOTALS)
            tests = [''.join(f' | where {t}' for t in r.sample(TESTS, r.randint(0, 2))) for _ in range(place.count('{}'))]
            q, path = place.format(*(f'{t} | {total}' for t in tests)), (field or 'value').split('.')
            ways = [k.split('.') for k in keys]
            found = places(answer(q, i), path, ways)
            if not found: continue
            at, value = r.choice(found)
            # The same query without the total: the rows themselves.
            rows = next(v for a, v in places(answer(place.split(' | sort')[0].format(*tests), i), path, ways) if a == at)
            at = [[k, text(v)] for k, v in zip(keys, at)]
            jobs.append(dict(src=SHOP + q, data=f'{tmp}/{i}', params={}, why=dict(field=field, at=at)))
            want.append((q, i, at, total.split('(')[0], value, sorted(x['id'] for x in rows)))
        wrong = 0
        same = lambda a, b: a == b or a is not None and text(a) == text(b)
        for (q, i, at, total, value, ids), res in zip(want, rust(jobs)):
            why = res.get('rows', [{}])[0]
            part = why.get('parts', [{}])[0]
            ok = ('error' not in res and len(why['parts']) == 1 and part['total'] == total and part['count'] == len(ids)
                  and same(why['value'], value) and same(part['value'], value) and sorted(x['id'] for x in part['rows']) == ids
                  and adds_up(total, part['value'], [x.get('value') for x in part['rows']]))
            if not ok:
                wrong += 1
                if wrong < 4: print(f'{q}\n  shop {i}, {at}\n  want {value} from {ids}\n  got  {res.get("error") or str(why)[:600]}')
    print(f'{n - wrong} of {n} numbers come with the right rows ({time.time() - t0:.0f}s)')
    sys.exit(wrong > 0)
