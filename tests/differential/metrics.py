"""Random metrics against their definitions written out, on random shops: `rows | m` has to be `rows | <definition>`.

The definitions are also run by the simulator where it knows every word, so both sides can't be wrong together.
"""
import tempfile, time
from common import *

TESTS = ['status == Paid', 'customer is some', 'placed > @2025-12-01', '!(items | empty)', 'total(this) > 5.0',
         '(this.payments | sum(amount)) < total(this)', 'customer?.city is some', '(items | any(qty > 2))']
TOTALS = ['count', 'sum(total(this))', 'sum(items | sum(qty))', 'max(placed)', 'min(total(this))', 'avg(total(this))',
          'any(status == Paid)', 'all(customer is some)', 'empty']
PLACES = ['(orders | group month(placed) as k) as g | select {{ k, x: g.rows | {} }}',
          '(orders | group status) as g | select {{ status, x: g.rows | {} }}',
          '(orders | where status != Placed | group customer) as g | select {{ customer, x: g.rows | {} }}',
          'customers as c | select {{ id, x: c.orders | {} }}',
          'customers as c | select {{ id, x: c.orders | where status != Paid | {} }}',
          '(orders | with k = year(placed) | group k) as g | select {{ k, x: g.rows | {} }}',
          '{{ x: orders | {} }}']


def definition(r):
    return ' | '.join([f'where {t}' for t in r.sample(TESTS, r.randint(0, 2))] + [r.choice(TOTALS)])


if __name__ == '__main__':
    n, t0, r = int(sys.argv[1]) if len(sys.argv) > 1 else 400, time.time(), random.Random(5)
    with tempfile.TemporaryDirectory() as tmp:
        shops = 20
        data = [shop(i) for i in range(shops)]
        for i in range(shops): write(f'{tmp}/{i}', data[i])
        jobs, want = [], []
        for _ in range(n):
            i, d, place = r.randrange(shops), definition(r), r.choice(PLACES)
            used, plain = f'metric m = orders | {d}\n{place.format("m")}', place.format(d)
            for q in (used, plain): jobs.append(dict(src=SHOP + q, data=f'{tmp}/{i}', params={}))
            p = sim.Program(SHOP + plain)
            want.append((used, p.type, from_sim(p.run(p.load(data[i])), p.type)))
        got = list(rust(jobs))
        wrong = 0
        for (q, t, a), used, plain in zip(want, got[::2], got[1::2]):
            b, c = [from_json(x['rows'], t, True) if 'rows' in x else x['error'] for x in (used, plain)]
            if a != b or b != c:
                wrong += 1
                if wrong < 4: print(f'{q}\n  simulator   {str(a)[:200]}\n  metric      {str(b)[:200]}\n  written out {str(c)[:200]}')
    print(f'{n - wrong} of {n} metrics match their definitions ({time.time() - t0:.0f}s)')
    sys.exit(wrong > 0)
