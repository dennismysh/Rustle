"""Random queries on a shop whose money, texts and days have named types: whatever still checks has to give what it gives
with plain types, and whatever doesn't has to say so with one of the names.

usage: named.py QUERIES SEED"""
import re, tempfile, time
from common import *
from random_queries import program

NAMES = dict(Money='Decimal', City='Text', Day='Date', Pieces='Int')
FIELDS = [('price', 'Money'), ('amount', 'Money'), ('city', 'City'), ('placed', 'Day'), ('qty', 'Pieces')]


def named(r):
    """The shop with some of its fields named."""
    schema = SHOP
    for f, t in FIELDS:
        if r.random() < .5: schema = re.sub(rf'(\b{f}:\s*){NAMES[t]}\b', rf'\g<1>{t}', schema)
    return ''.join(f'type {n} = {t}\n' for n, t in NAMES.items()) + schema


def settled(v):
    """Sets come in any order, also inside a row."""
    if isinstance(v, list): return sorted(map(settled, v), key=str)
    return {k: settled(x) for k, x in v.items()} if isinstance(v, dict) else v


if __name__ == '__main__':
    n, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    r, tally, why, bad = random.Random(seed), collections.Counter(), collections.Counter(), []
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(8): write(f'{tmp}/{i}', shop(i, i % 3 > 0))
        jobs = [(named(r), program(seed * 100000 + i), f'{tmp}/{i % 8}') for i in range(n)]
        plain = rust([dict(src=SHOP + q, data=d, params={}) for _, q, d in jobs])
        names = rust([dict(src=s + q, data=d, params={}) for s, q, d in jobs])
        for (s, q, _), a, b in zip(jobs, plain, names):
            ea, eb = a.get('error'), b.get('error')
            if ea and eb: tally['both refused'] += 1
            elif eb and eb.startswith('type') and re.search(r'\b(' + '|'.join(NAMES) + r')\b', eb): tally['refused by name'] += 1; why[re.sub(r'.*?: ', '', eb, count=1)[:110]] += 1
            elif not ea and not eb and settled(a['rows']) == settled(b['rows']): tally['same answer'] += 1
            else: bad.append((s[:400], q, ea or a['rows'][:3], eb or b['rows'][:3]))
    for b in bad[:4]: print('WRONG', *b, sep='\n  ', end='\n\n')
    if os.environ.get('WHY'): print(*(f'{k:5} {w}' for w, k in why.most_common(30)), sep='\n')
    print(f'{n} queries: {dict(tally)}, {len(bad)} wrong, {time.time() - t0:.0f} s')
    sys.exit(bool(bad))
