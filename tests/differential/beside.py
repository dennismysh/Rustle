"""`rustle test` on random queries: it has to pass what the simulator answers, and fail once a value in that is changed.
With a required field left out of the given rows, it has to say so or still pass.
Usage: beside.py QUERIES SEED"""
import re, tempfile, time
from common import *
import random_queries

ROWS = 'customers products orders order_items payments'.split()


def plain(v):
    if v is None: return 'none'
    if isinstance(v, bool): return str(v).lower()
    if isinstance(v, dt.date): return f'@{v}'
    if isinstance(v, str): return f'"{v}"'
    return f'{v:f}' if isinstance(v, D) else str(v)


class Writer:
    """Writes an answer, with the change `at` made to it. Counts how many there are to make."""
    def __init__(self, r, at=None): self.r, self.at, self.n = r, at, -1

    def here(self):
        self.n += 1
        return self.n == self.at

    def value(self, v, t):
        if t.k in ('Set', 'List'):
            out = [self.value(x, t.a) for x in v]
            if out and self.here(): out.pop(self.r.randrange(len(out)))
            if out and self.here(): out.append(self.r.choice(out))
            if t.k == 'List':
                odd = [i for i in range(len(out) - 1) if from_sim(v[i], t.a) != from_sim(v[i + 1], t.a)] if len(out) == len(v) else []
                if odd and self.here(): i = self.r.choice(odd); out[i], out[i + 1] = out[i + 1], out[i]
            else: self.r.shuffle(out)
            return '[' + ', '.join(out) + ']'
        if t.k == 'Rec':
            fs = [f'{n}: {self.value(v.f[n], u)}' for n, u in t.a.items() if n not in t.virt]
            self.r.shuffle(fs)
            return '{ ' + ', '.join(fs) + ' }'
        if t.k == 'Opt':
            if v is None: return 'none'
            return 'none' if self.here() else self.value(v.v, t.a)
        change = self.here()
        if t.k == 'Enum': return self.r.choice([s for s in STATUS if s != v.n]) if change else v.n
        if t.k == 'Decimal':
            v = D(v)
            return plain(v + D(1).scaleb(min(v.as_tuple().exponent, 0))) if change else plain(v) + ('0' if '.' in plain(v) and self.r.random() < .2 and len(plain(v)) < 30 else '')
        if not change: return plain(v)
        return plain(not v if isinstance(v, bool) else v + dt.timedelta(1) if isinstance(v, dt.date) else v + 'x' if isinstance(v, str) else v - 1)


NEEDED = [('customers', 'name'), ('products', 'name'), ('products', 'category'), ('orders', 'placed'), ('orders', 'status'), ('order_items', 'product'),
          ('order_items', 'qty'), ('order_items', 'price'), ('payments', 'order'), ('payments', 'amount')]


def given(data, without=None):
    out = []
    for t in ROWS:
        rows = [', '.join(f'{c}: {x[c] if c == "status" else plain(x[c])}' for c in COLUMNS[t].split() if x[c] is not None and (t, c) != without) for x in data[t]]
        out.append(f'given {t} = [\n' + ',\n'.join(f'  {{ {x} }}' for x in rows) + '\n]\n')
    return ''.join(out)


if __name__ == '__main__':
    n, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    exe = os.path.join(ROOT, 'target', os.environ.get('PROFILE', 'debug'), 'rustle')
    wrong, right, changed, told, unused, skipped = 0, 0, 0, 0, 0, collections.Counter()
    with tempfile.TemporaryDirectory() as tmp:
        open(f'{tmp}/schema.rustle', 'w').write(SHOP)

        def one(s):
            r = random.Random(s)
            q, data = random_queries.program(s), shop(s % 25, s % 3 > 0)
            os.makedirs(f'{tmp}/{s}')
            sim.TIES.clear()
            try:
                p = sim.Program(SHOP + q)
                a = p.run(p.load(data))
            except (sim.Overflow, sim.RustleError) as e: return type(e).__name__, None
            if sim.TIES: return 'order decided by chance', None
            count = Writer(random.Random(0))
            count.value(a, p.type)
            tests = [f'test "right" {{ expect {Writer(r).value(a, p.type)} }}\n']
            at = r.sample(range(count.n + 1), min(8, count.n + 1))
            tests += [f'test "wrong {i}" {{ expect {Writer(r, i).value(a, p.type)} }}\n' for i in at]
            open(f'{tmp}/{s}/q.rustle', 'w').write(q + '\n' + given(data) + ''.join(tests))
            left = r.choice([x for x in NEEDED if data[x[0]]] or NEEDED)
            open(f'{tmp}/{s}/less.rustle', 'w').write(q + '\n' + given(data, left) + tests[0])
            return None, (s, q, len(at), left)
        ready = [one(s) for s in range(seed, seed + n)]
        skipped.update(w for w, _ in ready if w)

        def run(x):
            p, less = (subprocess.run([exe, 'test', f'{tmp}/{x[0]}/{f}.rustle', '--schema', f'{tmp}/schema.rustle'], capture_output=True, text=True) for f in ('q', 'less'))
            return x, p.stdout, p.stderr, p.returncode, less.stdout
        with ThreadPoolExecutor(4) as ex: done = list(ex.map(run, [x for _, x in ready if x]))
        for (s, q, k, left), out, err, code, less in done:
            why = re.search('more than once|not supported|repeated', err + out)
            if why: skipped[why[0]] += 1; continue
            said = f'the query uses `{left[0]}.{left[1]}`' in less
            fine = said or '  passed  right\n' in less
            told, unused = told + said, unused + (fine and not said)
            if fine and '  passed  right\n' in out and out.count('  FAILED  wrong') == k and 'bad data' not in out and code == (k > 0): right += 1; changed += k; continue
            wrong += 1
            if wrong < 4: print(f'--- {s}: {q}\n{(out + err)[:1500]}\nwithout {left}: {less[:500]}')
    print(f'{right} answers passed and {changed} changed ones failed, {told} missed a field and {unused} did not need it, {wrong} wrong; skipped: {dict(skipped)} ({time.time() - t0:.0f}s)')
    sys.exit(wrong > 0)
