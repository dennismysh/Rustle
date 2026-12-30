"""Types from `rustle types`, against what the queries really give, by the checkers of the languages themselves.
Usage: languages.py QUERIES SEED. It needs tsc, mypy and cargo. The Rust part builds in target/types."""
import datetime, dataclasses, importlib.util, re, shutil, tempfile, time
from common import *
import random_queries

TABLES = '''enum Mood { Good, Bad, self, type }
table notes { key id: Text  mood: Mood  at: Instant  data: Json  more: Json?  v: Vector  w: Vector?  about: people? }
table people { key id: Int  name: Text  boss: loose people?  notes: many notes via about }
'''
NAMES = '''id self Self type class def from import None True str int list float date datetime Decimal Date Instant Id Any json r x_y Mood
    fn struct impl crate super let mut async await yield const enum interface function var new delete String Option Vec value _ __a
    read cls line x v0 constructor'''.split()
SINGLE = ['1', '1.50', '-3', '"it"', 'true', '@2024-02-29', '@2024-02-29T10:00:00Z', '@2024-02-29T10:00:00.25Z', 'none', '3.days', '(db.people | min(name))',
          '(db.people | count)', '(db.notes | max(at))', '(db.notes | empty)', 'divide(10, 3, 5)', '(db.notes | group mood | select { mood, n: rows | count })',
          '(db.people | select { name, boss, ns: this.notes | select { mood, data, w } })', '(db.notes | sort id | take 2)', '(db.notes | sort id | first)',
          '(db.notes as n | select { n, p: n.about })', '(db.notes | select { id, v, more })', '(db.people | sort id | select { name } | first)']


def record(r, deep=0):
    names = r.sample(NAMES, r.randint(1, 6))
    return '{ ' + ', '.join(f'{n}: {record(r, deep + 1) if deep < 3 and r.random() < .25 else r.choice(SINGLE)}' for n in names) + ' }'


PARAMS = 'param from: Date = @2026-01-01\nparam v: Vector?\nparam mood: Mood = Good\nparam who: people?\nparam least: Decimal?\n'


def query(r):
    k = r.random()
    if k < .15: return r.choice(SINGLE)
    if k < .5: return record(r)
    return r.choice(['people', 'notes']) + f' | select {record(r)}' if k < .9 else r.choice(['people', 'notes'])


def store(folder):
    os.makedirs(folder)
    with open(f'{folder}/people.csv', 'w') as f: f.write('id,name,boss\n1,Ann,7\n2,Bo,1\n3,"C ""q"" é",\n')
    rows = [['id', 'mood', 'at', 'data', 'more', 'v', 'w', 'about'],
            ['a', 'Good', '2026-01-01T00:00:00Z', '{"x": [1, 2.50, null], "type": "t"}', '', '[0.1, 2]', '', 1],
            ['b', 'self', '2026-01-01T00:00:00.123456Z', '[]', '5', '[-1, 1e-9]', '[1, 0]', ''],
            ['c', 'type', '1969-12-31T23:59:59Z', 'null', '"s"', '[0, 0]', '[0.5, 3]', 2]]
    with open(f'{folder}/notes.csv', 'w', newline='') as f: csv.writer(f).writerows(rows)


def types(folder, queries, schema, to):
    files = [f'{folder}/q{i}.rustle' for i in range(len(queries))]
    for f, q in zip(files, queries): open(f, 'w').write(q)
    open(f'{folder}/schema.rustle', 'w').write(schema)
    exe = os.path.join(ROOT, 'target', os.environ.get('PROFILE', 'debug'), 'rustle')
    return subprocess.run([exe, 'types', *files, '--schema', f'{folder}/schema.rustle', '--to', to], check=True, stdout=subprocess.PIPE, text=True).stdout


def back(x):
    """What Python made of a row, as JSON again."""
    if dataclasses.is_dataclass(x): return {f.name: back(getattr(x, f.name)) for f in dataclasses.fields(x)}
    if isinstance(x, list): return [back(y) for y in x]
    if isinstance(x, datetime.datetime): return x.astimezone(datetime.timezone.utc)
    return x


def same(got, want):
    if isinstance(got, dict) and isinstance(want, dict) and len(got) == len(want):
        plain = {}
        for n in want:
            own = next((o for o in (n, n + '_', 'x' + n) if o in got), None)
            if own is None or own in plain: break
            plain[own] = want[n]
        # A field that Json holds keeps its own names.
        return len(plain) == len(want) and all(same(got[k], plain[k]) for k in plain)
    if isinstance(got, list): return isinstance(want, list) and len(got) == len(want) and all(map(same, got, want))
    if isinstance(got, datetime.datetime): return got == datetime.datetime.fromisoformat(want.replace('Z', '+00:00'))
    if isinstance(got, datetime.date): return got.isoformat() == want
    if isinstance(got, (bool, type(None), str)) or isinstance(want, (bool, type(None), str)): return got is want or type(got) == type(want) == str and got == want
    return D(str(got)) == D(str(want))


def split(out):
    """The rows as they were written, digit by digit."""
    at, rows, read = len('{"rows": ['), [], json.JSONDecoder().raw_decode
    while out[at] == '{':
        end = read(out, at)[1]
        rows.append(out[at:end])
        at = end + 1
    return rows


def lines(cmd, **kw):
    p = subprocess.run(cmd, capture_output=True, text=True, **kw)
    return [] if p.returncode == 0 else (p.stdout + p.stderr).splitlines() or ['failed']


def typescript(folder, name, code, rows):
    open(f'{folder}/{name}.ts', 'w').write(code)
    use = [f'import * as t from "./{name}";']
    use += [f'export const q{i}: t.Q{i}[] = [\n' + ',\n'.join(ls) + '\n];' for i, ls in rows.items()]
    open(f'{folder}/{name}_use.ts', 'w').write('\n'.join(use))
    return lines(['tsc', '--strict', '--noEmit', '--noUnusedLocals', '--target', 'es2022', '--module', 'es2022', '--moduleResolution', 'bundler', f'{folder}/{name}_use.ts'])


def python(folder, name, code, rows):
    file = f'{folder}/{name}.py'
    open(file, 'w').write(code)
    out = lines(['mypy', '--strict', '--cache-dir', f'{folder}/cache', file])
    spec = importlib.util.spec_from_file_location(name, file)
    m = sys.modules[name] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    for i, ls in rows.items():
        for l in ls:
            try: x = back(getattr(m, f'read_q{i}')(l))
            except Exception as e: out.append(f'q{i}: {e!r} for {l[:300]}'); continue
            if not same(x, json.loads(l, parse_float=D)): out.append(f'q{i}: {x}\n  from {l[:300]}')
    return out


MAIN = '''fn read<T: serde::de::DeserializeOwned + serde::Serialize>(q: &str, lines: &str) {
    for l in lines.lines() {
        let want: serde_json::Value = serde_json::from_str(l).unwrap();
        match serde_json::from_str::<T>(l) {
            Err(e) => println!("{q}: {e} for {l}"),
            Ok(x) => if !same(&serde_json::to_value(x).unwrap(), &want) { println!("{q}: changed {l}") },
        }
    }
}
fn same(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    use serde_json::Value::*;
    match (a, b) {
        (Array(a), Array(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b)),
        (Object(a), Object(b)) => a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|w| same(v, w))),
        // One number can be written in two ways, as in 1e-9.
        (Number(a), Number(b)) => a == b || a.to_string().contains('e') | b.to_string().contains('e') && a.as_f64() == b.as_f64(),
        _ => a == b,
    }
}
'''


def cargo(parts):
    at = os.path.join(ROOT, 'target', 'types')
    shutil.rmtree(f'{at}/src', ignore_errors=True)
    os.makedirs(f'{at}/src')
    needs = {l[4:] for _, code, _ in parts for l in code.splitlines() if re.match(r'//! \w+ = ', l) and l != '//! serde_json = "1"'}
    open(f'{at}/Cargo.toml', 'w').write('[package]\nname = "types"\nversion = "0.0.0"\nedition = "2024"\n[workspace]\n[dependencies]\n' + '\n'.join(sorted(needs)))
    main = ''
    for name, code, rows in parts:
        open(f'{at}/src/{name}.rs', 'w').write(code)
        main = f'mod {name};\n{main}'
        for i, ls in rows.items(): open(f'{at}/src/{name}{i}.txt', 'w').write('\n'.join(ls))
    calls = [f'    read::<{n}::Q{i}>("{n} q{i}", include_str!("{n}{i}.txt"));\n' for n, _, rows in parts for i in rows]
    open(f'{at}/src/main.rs', 'w').write(main + MAIN + 'fn main() {\n' + ''.join(calls) + '}\n')
    p = subprocess.run(['cargo', 'run', '-q'], cwd=at, capture_output=True, text=True)
    out = (p.stderr + p.stdout).splitlines()
    # More digits than its Decimal holds, which the file warns of.
    return [l for l in out if not re.search(r'\d{29}', re.sub(r'(\d)\.(\d)', r'\1\2', l))]


if __name__ == '__main__':
    n, seed, t0 = int(sys.argv[1]), int(sys.argv[2]), time.time()
    r = random.Random(seed)
    with tempfile.TemporaryDirectory() as tmp:
        write(f'{tmp}/shop', shop(4))
        store(f'{tmp}/notes')
        parts, total = [], 0
        for name, schema, qs in [('shop', SHOP, [random_queries.program(seed + i) for i in range(n // 2)]), ('notes', TABLES, [(PARAMS if r.random() < .2 else '') + query(r) for _ in range(n - n // 2)])]:
            raw = subprocess.run([BATCH], input=''.join(json.dumps(dict(src=schema + q, data=f'{tmp}/{name}', params={})) + '\n' for q in qs), capture_output=True, text=True).stdout.splitlines()
            keep = [(q, w) for q, w in zip(qs, raw) if w.startswith('{"rows"')]
            if name == 'notes':
                for q, w in zip(qs, raw):
                    if w.startswith('{"error"') and 'not supported' not in w: print(q, w[:200])
            rows = {}
            for i, (_, w) in enumerate(keep):
                rows[i] = split(w)[:20]
                total += len(rows[i])
            os.makedirs(f'{tmp}/{name}q')
            parts.append((name, [q for q, _ in keep], schema, rows))
        def one(p, to, check): return check(tmp, f't_{p[0]}', types(f'{tmp}/{p[0]}q', p[1], p[2], to), p[3])
        jobs = [(p, *x) for p in parts for x in [('typescript', typescript), ('python', python)]]
        bad = {f'{j[0][0]} in {j[1]}': one(*j) for j in jobs}
        bad['Rust'] = cargo([(f't_{p[0]}', types(f'{tmp}/{p[0]}q', p[1], p[2], 'rust'), p[3]) for p in parts])
        for k, v in bad.items():
            if v: print(f'--- {k}: {len(v)}', *v[:12], sep='\n')
        print(f'{sum(len(p[1]) for p in parts)} queries, {total} rows, {sum(map(bool, bad.values()))} of {len(bad)} checks failed ({time.time() - t0:.0f}s)')
        sys.exit(any(bad.values()))
