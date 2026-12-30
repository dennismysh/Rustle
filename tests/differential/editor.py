"""Help for editors from `rustle lsp`, on random queries that are known to be right.
At every name in a query, that name has to be among what is offered there: with the whole query around it, and with
nothing after it. Whatever else is offered has to exist when it is picked. The type on hover is the one of `rustle check`.
Usage: editor.py QUERIES SEED"""
import re, tempfile, time
from common import *
import random_queries

DEFINES = {'as', 'with', 'let', 'fn', 'param', 'scan', 'metric', 'table', 'enum', 'asking'}
NOWHERE = re.compile(r'unknown (name|stage|type|table)|no field|no table|needs a (sorted list|set)|may be `none`|only for options')


class Editor:
    """An editor that talks to the server. `bytes`: it counts bytes, not UTF-16 units."""
    def __init__(self, folder, exe, bytes=False, snippets=True):
        self.p = subprocess.Popen([exe, 'lsp'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.n, self.bytes, self.marks = 0, bytes, {}
        can = {'general': {'positionEncodings': ['utf-8', 'utf-16'] if bytes else ['utf-16']},
               'textDocument': {'completion': {'completionItem': {'snippetSupport': snippets}}}}
        self.can = self.ask('initialize', {'capabilities': can, 'workspaceFolders': [{'uri': self.uri(folder), 'name': 'x'}]})
        self.tell('initialized', {})

    @staticmethod
    def uri(path): return 'file://' + urllib.parse.quote(str(path))

    def send(self, m):
        b = json.dumps(m).encode()
        self.p.stdin.write(b'Content-Length: %d\r\n\r\n' % len(b) + b)
        self.p.stdin.flush()

    def read(self):
        n = None
        while (line := self.p.stdout.readline()) != b'\r\n':
            assert line, 'the server ended'
            if line.lower().startswith(b'content-length:'): n = int(line[15:])
        m = json.loads(self.p.stdout.read(n))
        if m.get('method') == 'textDocument/publishDiagnostics': self.marks[m['params']['uri'], m['params']['version']] = m['params']['diagnostics']
        return m

    def tell(self, method, params): self.send({'jsonrpc': '2.0', 'method': method, 'params': params})

    def ask(self, method, params):
        self.n += 1
        self.send({'jsonrpc': '2.0', 'id': self.n, 'method': method, 'params': params})
        while (m := self.read()).get('id') != self.n: pass
        assert 'error' not in m, m
        return m['result']

    def put(self, path, text, version=1):
        uri, self.version = self.uri(path), version
        if version == 1: self.tell('textDocument/didOpen', {'textDocument': {'uri': uri, 'languageId': 'rustle', 'version': 1, 'text': text}})
        else: self.tell('textDocument/didChange', {'textDocument': {'uri': uri, 'version': version}, 'contentChanges': [{'text': text}]})

    def mistakes(self, path):
        """What is marked once the server has nothing else to do."""
        while (self.uri(path), self.version) not in self.marks: self.read()
        return self.marks[self.uri(path), self.version]

    def units(self, s): return len(s.encode()) if self.bytes else len(s.encode('utf-16-le')) // 2

    def place(self, text, at):
        start = text.rfind('\n', 0, at) + 1
        return {'line': text.count('\n', 0, at), 'character': self.units(text[start:at])}

    def offset(self, text, p):
        at = 0
        for _ in range(p['line']): at = text.index('\n', at) + 1
        n = p['character']
        while n > 0: n -= self.units(text[at]); at += 1
        return at

    def about(self, method, path, text, at):
        return self.ask('textDocument/' + method, {'textDocument': {'uri': self.uri(path)}, 'position': self.place(text, at)})

    def complete(self, path, text, at): return self.about('completion', path, text, at)['items']

    def pick(self, text, item):
        e = item['textEdit']
        a, b = self.offset(text, e['range']['start']), self.offset(text, e['range']['end'])
        new = e['newText'].replace('$0', '').replace('\\}', '}') if item['insertTextFormat'] == 2 else e['newText']
        return text[:a] + new + text[b:]


def names(text):
    """The names a query uses, and where they are, leaving out those that it defines there."""
    code = re.sub(r'"[^"]*"|//.*', lambda m: '"' * len(m[0]), text)
    found = [m for m in re.finditer(r'@[\w:.-]+|\d[\d.]*|[A-Za-z_]\w*', code)]
    for prev, m in zip([None, *found], found):
        if not m[0][0].isalpha() and m[0][0] != '_': continue
        if prev and prev[0] in DEFINES and not code[prev.end():m.start()].strip(): continue
        if re.match(r'\s*:', code[m.end():]) or re.search(r'\bend +$', code[:m.start()]): continue
        if re.match(r'\) *=>', code[m.end():]): continue
        yield m.start(), m[0]


SPEC = sorted(f for f in os.listdir(f'{ROOT}/tests/queries') if f.endswith('.rustle'))


def right(exe, folder, seed):
    """A schema, and a query that fits it."""
    for k in range(100):
        q = random_queries.program(seed * 100 + k) if seed % 3 or k else open(f'{ROOT}/tests/queries/{SPEC[seed // 3 % len(SPEC)]}').read()
        if seed % 2: q = '// é 😀 of "all\n' + q
        if seed % 5 == 1: q = q.replace(' | select', '\n  | select')
        open(f'{folder}/schema.rustle', 'w').write(SHOP)
        open(f'{folder}/q.rustle', 'w').write(q)
        p = subprocess.run([exe, 'check', f'{folder}/q.rustle', '--schema', f'{folder}/schema.rustle'], capture_output=True, text=True)
        if p.returncode == 0: return q, p.stdout.strip()
    raise SystemExit(f'no query for {seed}: {p.stderr}')


def main():
    n, seed = int(sys.argv[1]) if len(sys.argv) > 1 else 40, int(sys.argv[2]) if len(sys.argv) > 2 else 0
    exe = os.path.join(ROOT, 'target', os.environ.get('PROFILE', 'debug'), 'rustle')
    r, start = random.Random(seed), time.time()
    asked = missing = picked = bad = typed = wrong = 0
    with tempfile.TemporaryDirectory() as folder:
        for i in range(n):
            here = f'{folder}/{i} é'
            os.makedirs(here)
            query, out = right(exe, here, seed * 1000 + i)
            path = f'{here}/q.rustle'
            e, v = Editor(here, exe, bytes=i % 2, snippets=i % 3 > 0), 1
            e.put(path, query)
            if m := e.mistakes(path): print('MARKED', m, '\n' + query); wrong += 1; continue
            all = list(names(query))
            for at, name in r.sample(all, min(12, len(all))):
                # Some letters of the name are there already.
                cut = at + r.randint(0, len(name) - 1)
                for text in [query[:cut] + query[at + len(name):], query[:cut]]:
                    v += 1
                    e.put(path, text, v)
                    items = e.complete(path, text, cut)
                    asked += 1
                    if name not in [x['label'].removeprefix('this.').removeprefix('db.') for x in items]:
                        missing += 1
                        print(f'MISSING {name} at {at} in\n{text[:cut]}§{text[cut:]}\n   {[x["label"] for x in items][:30]}')
                    if not items: continue
                    x = r.choice(items)
                    if x['kind'] == 14 and x['label'] not in ('first', 'take', 'scan', 'lag'): continue
                    # Only some of what is offered goes with what comes next: a function with `(`, a row with `.`.
                    if query[at + len(name):][:1] in ('(', '.', '?'): continue
                    full = query[:cut] + query[at + len(name):]
                    after = e.pick(full, x)
                    v += 1
                    e.put(path, after, v)
                    picked += 1
                    for m in e.mistakes(path):
                        near = e.offset(after, m['range']['start'])
                        if NOWHERE.search(m['message']) and f'`{x["label"].split(".")[-1]}`' in m['message'].split(';')[0] and at - 1 <= near <= cut + len(x['label']):
                            bad += 1
                            print(f'BAD {x["label"]}: {m["message"]}\n{after}')
            v += 1
            e.put(path, query, v)
            stages = [m.end() for m in re.finditer(r'\| *(?=[a-z])', query)]
            if stages and len(out) <= 72:
                said = [(e.about('hover', path, query, s) or {'contents': {'value': ''}})['contents']['value'] for s in stages]
                typed += 1
                if not any(f'\n{out}\n' in s for s in said): wrong += 1; print('TYPE', out, said, query)
            e.ask('shutdown', {}); e.tell('exit', None)
            assert e.p.wait(10) == 0
    print(f'{n} queries: {asked} names asked for, {missing} not offered; {picked} offers picked, {bad} that do not exist; {typed} types on hover; {wrong} wrong; {time.time() - start:.0f} s')
    sys.exit(bool(missing or bad or wrong))


if __name__ == '__main__': main()
