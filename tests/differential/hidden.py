"""Rules: a random query must say the same about two shops that differ only in rows it may not see.

What those hidden rows hold is as awkward as possible: numbers that overflow, far dates, a text to look for.
    python3 hidden.py [queries] [round]        (EAGER=1 PARQUET=1 for the shortcuts for large tables)"""
import collections, copy, datetime as dt, random, sys, tempfile
from decimal import Decimal as D
import common as C, random_queries as Q

SPOILT = dict(qty=[2**63 - 1, -2**63, 0], price=[D('9999999999.99'), D('-9999999999.99')],
              amount=[D('9999999999.99')], name=['HIDDEN'], email=['HIDDEN'],
              placed=[dt.date(9999, 12, 31), dt.date(1, 1, 1)])
KEYS = dict(customers=['id'], products=['sku'], orders=['id'], payments=['id'], order_items=['order', 'line'])


def spoil(r, shop, tests):
    """The shop with other values in its hidden rows, as long as they stay hidden, and how many those are."""
    key = lambda t, x: [x[k] for k in KEYS[t]]
    left, out, n = Q.hide(shop, tests), copy.deepcopy(shop), 0
    for t, rows in out.items():
        seen = [key(t, x) for x in left[t]]
        for x in rows:
            if key(t, x) in seen:
                continue
            n += 1
            for c, values in SPOILT.items():
                if c in x:
                    was, x[c] = x[c], r.choice(values)
                    if Q.hide(out, tests) != left:
                        x[c] = was
    return out, n


def unordered(x):
    if isinstance(x, list):
        return sorted((unordered(y) for y in x), key=repr)
    return {k: unordered(v) for k, v in x.items()} if isinstance(x, dict) else x


def main(n=1000, first=1, shops=24):
    r = random.Random(first)
    kinds, hidden = collections.Counter(), 0
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(shops):
            shop, tests = Q.shop(i + first * 31, False), Q.RULES[i % len(Q.RULES)][1]
            other, k = spoil(r, shop, tests)
            hidden += k
            C.write(f'{tmp}/{i}a', shop)
            C.write(f'{tmp}/{i}b', other)
        jobs = []
        for s in range(first * 100_000, first * 100_000 + n):
            i = s % shops
            src = Q.SHOP + Q.ASKING + Q.RULES[i % len(Q.RULES)][0] + Q.program(s)
            job = dict(src=src, params={}, asking={'user.city': 'Durham', 'user.order': '3'})
            if s % 4 == 0:
                job['why'] = dict(field=None, at=[])
            jobs += [dict(job, data=f'{tmp}/{i}{v}') for v in 'ab']
        out = C.rust(jobs)
        for j in range(0, len(out), 2):
            a, b = unordered(out[j]), unordered(out[j + 1])
            leak = a != b or 'HIDDEN' in str(b)
            kinds['LEAK' if leak else 'both fail' if 'error' in a else 'the same'] += 1
            if leak and kinds['LEAK'] < 4:
                print('LEAK', jobs[j]['src'][len(Q.SHOP):], str(a)[:400], str(b)[:400], sep='\n')
    print(f'{hidden} hidden rows;', dict(kinds))
    return kinds['LEAK'] == 0


if __name__ == '__main__':
    sys.exit(not main(*map(int, sys.argv[1:3])))
