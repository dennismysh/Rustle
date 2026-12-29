"""`expand` and loose references on random graphs, some with cycles: the Rust build against the simulator.

usage: expand.py [graphs]"""
import tempfile
from common import *

SCHEMA = '''
table employees { key id: Id  name: Text  manager: employees?  mentor: loose employees
  reports: many employees via manager  mentees: many employees via mentor }
param boss: employees
'''
QUERIES = [
    'employees | where manager == some(boss) | expand reports',
    'employees | where manager == some(boss) | expand reports as depth',
    'employees | where manager == some(boss) | expand reports as depth to 2 | select { id, depth }',
    'employees | expand reports as depth to 0 | count',
    'employees | select { id, below: this.reports | expand reports as d | select { id, d, name } | sort d, id }',
    'employees | select { id, n: this.reports | expand reports | count }',
    'employees | where manager == some(boss) | expand (reports as r | where r.name != "Bo") as depth | sort depth desc, name | take 3',
    'employees | where id == boss | expand (db.employees as x | where x.mentor?.manager is some && x.name == "Ann") | select { id }',
    'employees | where id == boss | expand mentees as depth | flatten manager as m | select { id, depth, boss: m.name }',
    'employees | select { id, mentor: mentor?.name, theirs: mentor?.manager?.name ?? "nobody" }',
    'employees | where mentor?.name is none | select { id, mentor }',
]

if __name__ == '__main__':
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    progs = [sim.Program(SCHEMA + q) for q in QUERIES]
    jobs, want, bad = [], [], 0
    with tempfile.TemporaryDirectory() as tmp:
        for seed in range(n):
            r = random.Random(seed)
            k = r.randint(1, 14)
            boss = r.randint(1, min(k, 3))
            up = lambda i: r.randint(1, k) if seed % 3 == 0 else r.randint(1, i - 1) if i > 1 else None
            E = [dict(id=i, name=r.choice(['Ann', 'Bo', 'Cy']), manager=None if r.random() < .15 else up(i), mentor=r.randint(1, k + 4)) for i in range(1, k + 1)]
            write(f'{tmp}/{seed}', dict(employees=E), dict(employees='id name manager mentor'))
            for q, p in zip(QUERIES, progs):
                jobs.append(dict(src=SCHEMA + q, data=f'{tmp}/{seed}', params=dict(boss=str(boss))))
                want.append((q, seed, p.type, from_sim(p.run(p.load(dict(employees=E)), boss=boss), p.type)))
        for r, (q, seed, t, a) in zip(rust(jobs), want):
            b = r.get('error') or from_json(r['rows'], t, True)
            if a != b:
                bad += 1
                if bad < 6: print(f'--- graph {seed}: {q}\n  simulator {str(a)[:300]}\n  rust      {str(b)[:300]}')
    print(f'{len(jobs) - bad} of {len(jobs)} answers match ({len(QUERIES)} queries, {n} graphs)')
    sys.exit(bool(bad))
