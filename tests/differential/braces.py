"""The layout rule in Python, for giving indented queries to the simulator, which only reads braces."""
from simulator import ParseError, lex

OPEN = {'where', 'flatten', '='}
class B:
    def __init__(s, i, close, kind, parent, name): s.i, s.close, s.kind, s.parent, s.name = i, close, kind, parent, name
def braces(src):
    """Rule: whatever follows an indented block it could also have belonged to must be preceded by `end <name>`."""
    out, st, opener, prev, after, depth = [], [], None, 0, None, 0
    def err(m): raise ParseError(f'line {no}: {m}')
    def note(toks):                      # remember the newest field, whose name an `end` must repeat
        if st and st[-1].kind == 'select': st[-1].name = toks[0] if len(toks) > 1 and toks[1] == ':' else toks[-1]
    for no, line in enumerate(src.split('\n'), 1):
        toks = [v for _, v in lex(line)[:-1]]
        if not toks: continue
        lead = line[:len(line) - len(line.lstrip())]
        if depth: out.append(line); depth += sum(v in '({[' for v in toks) - sum(v in ')}]' for v in toks); continue   # inside brackets, layout is off
        if '\t' in lead: err('indent with spaces, not tabs')
        i = len(lead); stage = toks[0] == '|'
        if opener:
            if i <= prev: err('expected an indented block')
            if stage: err('expected a value, found a stage')
            st.append(B(i, *opener)); opener = None; note(toks)
        else:
            shut = []
            while st and i < st[-1].i: shut.append(st.pop())
            infields = st and st[-1].kind in ('select', 'match') and i == st[-1].i
            if toks[0] == 'end' and len(toks) == 2:
                if after: err('two `end`s in a row')
                want = st[-1].name if infields else shut[-1].name if shut and shut[-1].parent == i else None
                if not shut or toks[1] != want: err('this `end` does not match the block above' + (f', which is `{want}`' if want else ''))
                if toks[1] in [b.name for b in (shut if infields else shut[:-1]) + (st[:-1] if infields else st) if b.kind != 'match']: err(f'two nested blocks are called `{toks[1]}`; rename one')
                out += [b.close for b in shut]; after = (i, 'field' if infields else 'stage'); prev = i; continue
            if after:
                if i != after[0] or stage != (after[1] == 'stage'): err('what follows `end` must line up with it')
            else:
                if infields and st[-1].kind == 'select' and any(b.kind == 'select' for b in shut): err(f'this field could belong to the block above; indent it, or write `end {st[-1].name}` first')
                if shut and stage and shut[-1].kind == 'match': err('write `end match` before a stage that applies to the whole match')
            for b in shut: out.append(b.close)
            if shut and stage and i != shut[-1].parent: err('does not line up with the stage that opened the block')
            if infields:
                if stage: err('this stage lines up with the fields')
                out.append(','); note(toks)
        after = None; out.append(line); prev = i
        depth = sum(v in ('(', '{', '[') for v in toks) - sum(v in (')', '}', ']') for v in toks)
        if depth: continue
        if toks[-1] == 'select': out.append('{'); opener = ('}', 'select', i, None)
        elif 'match' in toks and '{' not in toks[len(toks) - toks[::-1].index('match'):]: out.append('{'); opener = ('}', 'match', i, 'match')
        elif toks[-1] in OPEN: out.append('('); opener = (')', 'paren', i, toks[-2] if toks[-1] == '=' else None)
    if after: err('nothing after `end`')
    if opener: err('empty block')
    return '\n'.join(out + [b.close for b in reversed(st)])
