"""A slow, simple interpreter for the whole language, written before the Rust version and kept to check it.
strict=False (default) is the current spec; strict=True is the first draft."""
import re, decimal, datetime as dt
from decimal import Decimal as D
from zoneinfo import ZoneInfo

class RustleError(Exception): pass
class ParseError(RustleError): pass
class TypeErr(RustleError): pass
class Overflow(RustleError): pass
class DataError(RustleError): pass

# ---------- values ----------
class Rec:
    __slots__ = ('f', 'v', 'h')
    def __init__(s, f, v=None): s.f, s.v, s.h = f, v or {}, None
    def __eq__(s, o): return isinstance(o, Rec) and s.f == o.f
    def __hash__(s):
        if s.h is None: s.h = hash(frozenset(s.f.items()))
        return s.h
    def get(s, k): return s.f[k] if k in s.f else s.v[k]()
    def __repr__(s): return '{' + ', '.join(f'{k}: {v!r}' for k, v in s.f.items()) + '}'
class RSet:
    __slots__ = ('x', 'h')
    def __init__(s, it): s.x, s.h = list(dict.fromkeys(it)), None
    def __iter__(s): return iter(s.x)
    def __len__(s): return len(s.x)
    def __eq__(s, o): return isinstance(o, RSet) and set(s.x) == set(o.x)
    def __hash__(s):
        if s.h is None: s.h = hash(frozenset(s.x))
        return s.h
    def __repr__(s): return '{' + ', '.join(map(repr, s.x)) + '}'
class RList(tuple): pass
class Some:
    __slots__ = ('v',)
    def __init__(s, v): s.v = v
    def __eq__(s, o): return isinstance(o, Some) and s.v == o.v
    def __hash__(s): return hash(('some', s.v))
    def __repr__(s): return f'some({s.v!r})'
class Enum:
    __slots__ = ('n', 'i')
    def __init__(s, n, i): s.n, s.i = n, i
    def __eq__(s, o): return isinstance(o, Enum) and s.n == o.n
    def __hash__(s): return hash(s.n)
    def __repr__(s): return s.n

def bare(v):
    """A row without the sets and lists inside it, which decide the order of rows only as a last resort."""
    if isinstance(v, Some): return Some(bare(v.v))
    if isinstance(v, Rec): return Rec({k: bare(x) for k, x in v.f.items() if not isinstance(x, (RSet, tuple))})
    return v
def order(v):
    if v is None: return (0,)
    if isinstance(v, Some): return (1, order(v.v))
    if isinstance(v, Enum): return (v.i,)
    if isinstance(v, Rec): return tuple(order(v.f[k]) for k in sorted(v.f))
    if isinstance(v, RSet): return tuple(sorted(order(x) for x in v))
    if isinstance(v, tuple): return tuple(order(x) for x in v)
    return (v,)

# ---------- types ----------
class T:
    def __init__(s, k, a=None, **kw): s.k, s.a = k, a; s.__dict__.update(kw)
    def __repr__(s): return show(s)
BOOL, INT, DEC, TEXT, DATE, INST, DUR, AUTO, NEVER = (T(x) for x in
    ('Bool', 'Int', 'Decimal', 'Text', 'Date', 'Instant', 'Duration', 'Auto', 'Never'))
PRIM = {t.k: t for t in (BOOL, INT, DEC, TEXT, DATE, INST, DUR, AUTO)}
def Opt(t): return T('Opt', t)
def IdT(t): return T('Id', t)
def Loose(t): return T('Loose', t)
def RecT(f, virt=()): return T('Rec', f, virt=frozenset(virt))
def SetT(e, keys=(), det=None, via=None, k='Set'):
    return T(k, e, keys=frozenset(map(frozenset, keys)), det=det, via=via)
def show(t):
    if t.k == 'Opt': return show(t.a) + '?'
    if t.k == 'Id': return f'Id<{t.a}>'
    if t.k == 'Loose': return f'loose {t.a}'
    if t.k == 'Enum': return t.a
    if t.k == 'Rec': return '{ ' + ', '.join(f'{k}: {show(v)}' for k, v in t.a.items() if k not in t.virt) + ' }'
    if t.k == 'Set': return '{ ' + show(t.a) + ' }'
    if t.k == 'List': return '[ ' + show(t.a) + ' ]'
    return t.k
def same(a, b):
    if a.k != b.k: return False
    if a.k in ('Opt', 'Set', 'List'): return same(a.a, b.a)
    if a.k in ('Id', 'Enum', 'Loose'): return a.a == b.a
    if a.k == 'Rec':
        x = {k: v for k, v in a.a.items() if k not in a.virt}; y = {k: v for k, v in b.a.items() if k not in b.virt}
        return x.keys() == y.keys() and all(same(x[k], y[k]) for k in x)
    return True
def join(a, b):
    if a.k == 'Never': return b
    if b.k == 'Never': return a
    if {a.k, b.k} == {'Int', 'Decimal'}: return DEC
    if {a.k, b.k} == {'Id', 'Loose'} and a.a == b.a: return Loose(a.a)
    if a.k == b.k == 'Opt':
        j = join(a.a, b.a); return j and Opt(j)
    return a if same(a, b) else None

# ---------- lexer / parser ----------
TOK = re.compile(r'''(?P<ws>\s+|//[^\n]*)|(?P<inst>@\d{4}-\d\d-\d\dT[\d:]+Z)|(?P<date>@\d{4}-\d\d-\d\d)
 |(?P<num>\d+\.\d+|\d+)|(?P<str>"[^"]*")|(?P<id>[A-Za-z_]\w*)
 |(?P<op>\?\?|\?\.|=>|==|!=|<=|>=|&&|\|\||\.\.|[|{}()\[\],:.=<>!+\-*/?])''', re.X)
def lex(s):
    i, out = 0, []
    while i < len(s):
        m = TOK.match(s, i)
        if not m: raise ParseError(f'unexpected {s[i]!r}')
        if m.lastgroup != 'ws': out.append((m.lastgroup, m.group()))
        i = m.end()
    return out + [('eof', '')]
STAGES = {'where','with','select','group','flatten','distinct','union','minus','intersect','sort','take','first','scan','lag','expand'}
AGGS = {'count','sum','min','max','avg','any','all','empty'}

class P:
    def __init__(s, src): s.t, s.i = lex(src), 0
    @property
    def v(s): return s.t[s.i][1] if s.t[s.i][0] != 'str' else None
    def peek(s, n=1): return s.t[min(s.i + n, len(s.t) - 1)][1]
    def nx(s): s.i += 1; return s.t[s.i - 1]
    def at(s, *x): return s.v in x and s.t[s.i][0] != 'eof'
    def eat(s, x):
        if s.at(x): s.i += 1; return True
        return False
    def need(s, x):
        if not s.eat(x): raise ParseError(f'expected {x!r}, found {s.t[s.i][1]!r}')
    def ident(s):
        k, v = s.nx()
        if k != 'id': raise ParseError(f'expected a name, found {v!r}')
        return v
    def program(s):
        d = dict(enums={}, tables={}, params=[], fns={}, lets={}, main=None)
        while s.t[s.i][0] != 'eof':
            nxt_id = s.t[s.i + 1][0] == 'id'
            if s.at('enum') and nxt_id:
                s.nx(); n = s.ident(); s.need('{'); c = [s.ident()]
                while s.eat(','): c.append(s.ident())
                s.need('}'); d['enums'][n] = c
            elif s.at('table') and nxt_id:
                s.nx(); n = s.ident(); d['tables'][n] = s.table()
                if s.eat('from'): d['tables'][n]['src'] = s.nx()[1][1:-1]
            elif s.at('param') and nxt_id:
                s.nx(); n = s.ident(); s.need(':'); t = s.type(); d['params'].append((n, t, s.pipe() if s.eat('=') else None))
            elif s.at('fn') and nxt_id:
                s.nx(); n = s.ident(); s.need('('); ps = []
                while not s.at(')'):
                    p = s.ident(); s.need(':'); ps.append((p, s.type())); s.eat(',')
                s.need(')'); s.need('='); d['fns'][n] = (ps, s.pipe())
            elif s.at('let') and nxt_id:
                s.nx(); n = s.ident(); s.need('='); d['lets'][n] = s.pipe()
            elif d['main'] is None: d['main'] = s.pipe()
            else: raise ParseError(f'unexpected {s.t[s.i][1]!r} after the query')
        return d
    def table(s):
        s.need('{'); f, key, many, uniq, chk = {}, [], {}, [], []
        while not s.eat('}'):
            if s.at('unique') and s.peek(2) != ':' and s.peek() != ':': s.nx(); uniq.append(s.ident()); continue
            if s.at('check') and s.peek() != ':': s.nx(); chk.append(s.oror()); continue
            if s.at('key') and s.peek() == '(':
                s.nx(); s.nx(); key.append(s.ident())
                while s.eat(','): key.append(s.ident())
                s.need(')'); continue
            isk = s.at('key') and s.peek() != ':' and s.eat('key')
            n = s.ident(); s.need(':')
            if isk: key.append(n)
            if s.at('many'): s.nx(); t = s.ident(); s.need('via'); many[n] = (t, s.ident())
            else: f[n] = s.type()
        return dict(f=f, key=key, many=many, uniq=uniq, chk=chk)
    def type(s):
        if s.eat('['): t = ('list', s.type()); s.need(']')
        elif s.eat('{'):
            if s.at('..') or s.peek() == ':':
                f, open_ = {}, False
                while not s.eat('}'):
                    if s.eat('..'): open_ = True
                    else: n = s.ident(); s.need(':'); f[n] = s.type()
                    s.eat(',')
                t = ('rec', f, open_)
            else: t = ('set', s.type()); s.need('}')
        elif s.at('loose') and s.t[s.i + 1][0] == 'id': s.nx(); t = ('loose', s.ident())
        else: t = ('name', s.ident())
        return ('opt', t) if s.eat('?') else t
    def pipe(s):
        e = s.oror(); alias = s.ident() if s.at('as') and s.eat('as') else None; st = []
        while s.eat('|'): st.append(s.stage())
        return ('pipe', e, alias, st) if st or alias else e
    def fields(s):
        s.need('{'); out = []
        while not s.eat('}'):
            if s.t[s.i][0] == 'id' and s.peek() == ':': n = s.ident(); s.nx(); e = s.pipe()
            else:
                e = s.pipe(); n = s.auto(e)
            if any(n == m for m, _ in out): raise ParseError(f'field `{n}` appears twice; rename one')
            out.append((n, e))
            if not s.at('}'): s.need(',')
        return out
    def auto(s, e):
        if e[0] == 'name': return e[1]
        if e[0] == 'get': return e[2]
        raise ParseError('a computed field needs a name')
    def stage(s):
        n = s.ident()
        if n == 'where': return ('where', s.oror())
        if n == 'with': x = s.ident(); s.need('='); return ('with', x, s.oror())
        if n == 'select': return ('select', s.fields())
        if n == 'group':
            e = s.oror(); return ('group', e, s.ident() if s.eat('as') else s.auto(e))
        if n == 'flatten': e = s.oror(); s.need('as'); return ('flatten', e, s.ident())
        if n in ('union', 'minus', 'intersect'): return ('setop', n, s.oror())
        if n == 'sort':
            ks = []
            while True:
                e = s.oror(); d = s.eat('desc'); ks.append((e, d))
                if not (s.at(',') and not (s.t[s.i+1][0] == 'id' and s.peek(2) == ':')): break
                s.nx()
            return ('sort', ks)
        if n == 'take': return ('take', s.oror())
        if n in ('first', 'distinct'): return (n,)
        if n == 'expand':
            e = s.oror(); d = s.ident() if s.eat('as') else None
            return ('expand', e, d, s.oror() if s.eat('to') else None)
        if n == 'scan': x = s.ident(); s.need('='); a = s.oror(); s.need('then'); return ('scan', x, a, s.oror())
        if n == 'lag': s.need('as'); return ('lag', s.ident())
        if n in AGGS:
            a = None
            if n not in ('count', 'empty'): s.need('('); a = s.pipe(); s.need(')')
            return ('agg', n, a)
        return ('call', n, s.args() if s.at('(') else [])
    def args(s):
        s.need('('); a = []
        while not s.eat(')'):
            a.append(s.pipe())
            if not s.at(')'): s.need(',')
        return a
    def bin(s, ops, sub):
        e = sub()
        while s.at(*ops): o = s.nx()[1]; e = ('bin', o, e, sub())
        return e
    def oror(s): return s.bin(('||',), s.andand)
    def andand(s): return s.bin(('&&',), s.cmp)
    def cmp(s):
        e = s.dflt()
        if s.at('==', '!=', '<', '>', '<=', '>='): o = s.nx()[1]; return ('bin', o, e, s.dflt())
        if s.eat('in'): return ('in', e, s.dflt())
        if s.eat('is'):
            w = s.ident()
            if w not in ('some', 'none'): raise ParseError('expected `some` or `none` after `is`')
            return ('is', w, e)
        return e
    def dflt(s): return s.bin(('??',), s.add)
    def add(s): return s.bin(('+', '-'), s.mul)
    def mul(s): return s.bin(('*', '/'), s.un)
    def un(s):
        if s.eat('!'): return ('not', s.un())
        if s.eat('-'): return ('neg', s.un())
        e = s.atom()
        while s.at('.', '?.'):
            o = s.nx()[1]; f = s.ident()
            e = ('method', e, f, s.args()) if s.at('(') and o == '.' else ('get', e, f, o == '?.')
        return e
    def atom(s):
        k, v = s.nx()
        if k == 'num': return ('lit', DEC if '.' in v else INT, D(v) if '.' in v else int(v))
        if k == 'str': return ('lit', TEXT, v[1:-1])
        if k == 'date': return ('lit', DATE, dt.date.fromisoformat(v[1:]))
        if k == 'inst': return ('lit', INST, dt.datetime.fromisoformat(v[1:].replace('Z', '+00:00')))
        if v == '(': e = s.pipe(); s.need(')'); return e
        if v == '{' : s.i -= 1; return ('record', s.fields())
        if k != 'id': raise ParseError(f'unexpected {v!r}')
        if v in ('true', 'false'): return ('lit', BOOL, v == 'true')
        if v == 'none': return ('lit', Opt(NEVER), None)
        if v == 'some' and s.at('('): return ('some', s.args()[0])
        if v == 'if':
            c = s.oror(); s.need('then'); a = s.oror(); s.need('else'); return ('if', c, a, s.oror())
        if v == 'match':
            e = s.oror(); s.need('{'); arms = []
            while not s.eat('}'):
                ps = []
                while True:
                    n = s.ident(); b = None
                    if s.eat('('): b = s.ident(); s.need(')')
                    ps.append((n, b))
                    if not s.eat(','): break
                s.need('=>'); arms.append((ps, s.pipe()))
                if not s.at('}'): s.need(',')
            return ('match', e, arms)
        if s.at('('): return ('call', v, s.args())
        return ('name', v)

# ---------- checker, compiling to closures ----------
LIM = 2**63
TIES = []  # filled when only a nested set, or nothing, decides which of two rows comes first
def ck(n):
    if isinstance(n, int) and not isinstance(n, bool) and not -LIM <= n < LIM: raise Overflow('Int overflow')
    if isinstance(n, D) and len(n.as_tuple().digits) > 38: raise Overflow('Decimal overflow')
    return n
def quotient(a, b, digits=12):
    return ck((D(a) / D(b)).quantize(D(1).scaleb(-digits), decimal.ROUND_HALF_EVEN))
def pre(p, x): return x if p == '' else f'{p}.{x}'
class Row:
    def __init__(s, t, slot): s.t, s.slot = t, slot
class Var:
    def __init__(s, n, t, slot, row=None): s.n, s.t, s.slot, s.row = n, t, slot, row

class Program:
    def __init__(s, src, strict=False, **opt):
        d = P(src).program(); s.d, s.strict, s.n, s.stack = d, strict, 0, []
        s.opt = dict(outer=False, deref_args=not strict, fix=not strict, need_all=strict, opt_flatten=not strict); s.opt.update(opt)
        s.enums = {n: T('Enum', n, cases=c) for n, c in d['enums'].items()}
        s.rows = {}
        for n, t in d['tables'].items():
            if not t['key']: raise TypeErr(f'table `{n}` needs a key; use `key row: Auto` if the data has none')
        for n, t in d['tables'].items():
            f = {c: (IdT(n) if ty == ('name', 'Id') else s.ty(ty)) for c, ty in t['f'].items()}
            s.rows[n] = RecT(f)
        for n, t in d['tables'].items():
            r = s.rows[n]
            for m, (ct, via) in t['many'].items():
                if ct not in s.rows: raise TypeErr(f'unknown table `{ct}`')
                vt = s.rows[ct].a.get(via); vt = vt and (vt.a if vt.k == 'Opt' else vt)
                if not vt or vt.k not in ('Id', 'Loose') or vt.a != n: raise TypeErr(f'`{ct}.{via}` is not a reference to `{n}`')
                k = t['key']
                r.a[m] = SetT(s.rows[ct], [d['tables'][ct]['key']], None if strict else frozenset(k),
                              None if strict or len(k) > 1 else (via, k[0]))
            r.virt = frozenset(t['many'])
        s.params = {n: s.ty(t) for n, t, _ in d['params']}
        if d['main'] is None: raise ParseError('no query')
        s.type, s.run_, _ = s.ck(d['main'], [])
    def slot(s): s.n += 1; return s.n
    def ty(s, t):
        if t[0] == 'opt': return Opt(s.ty(t[1]))
        if t[0] == 'set': return SetT(s.ty(t[1]))
        if t[0] == 'list': return SetT(s.ty(t[1]), k='List')
        if t[0] == 'rec': return RecT({k: s.ty(v) for k, v in t[1].items()})
        n = t[1]
        if t[0] == 'loose':
            if n not in s.d['tables']: raise TypeErr(f'unknown table `{n}`')
            return Loose(n)
        if n in PRIM: return PRIM[n]
        if n in s.enums: return s.enums[n]
        if n in s.d['tables']: return IdT(n)
        raise TypeErr(f'unknown type `{n}`')
    # names
    def name(s, n, sc):
        cur = next((x for x in reversed(sc) if isinstance(x, Row)), None)
        outer = None
        for x in reversed(sc):
            if isinstance(x, Var) and x.n == n:
                return x.t, (lambda e, k=x.slot: e[k]), ('' if x.row and cur and x.row is cur else None)
            if isinstance(x, Row) and x.t.k == 'Rec':
                if n == 'this' and x is cur: return x.t, (lambda e, k=x.slot: e[k]), ''
                if n in x.t.a:
                    if s.opt['fix'] and x is cur and n in s.rows: raise TypeErr(f'`{n}` is both a field of this row and a table; write `this.{n}` or `db.{n}`')
                    if x is cur or s.opt['outer']: return s.fld(x.t, n), (lambda e, k=x.slot: e[k].get(n)), n if x is cur else None
                    outer = True
        if outer and n not in s.rows and n not in s.d['lets'] and n not in s.params:
            raise TypeErr(f'`{n}` belongs to an outer row; name that row with `as`')
        if n in s.params: return s.params[n], (lambda e: e['param'][n]), None
        if n in s.d['lets']:
            if n in s.stack: raise TypeErr(f'`{n}` is defined in terms of itself')
            s.stack.append(n); t, r, _ = s.ck(s.d['lets'][n], []); s.stack.pop(); return t, r, None
        if n in s.rows:
            return SetT(s.rows[n], [s.d['tables'][n]['key']]), (lambda e: e['db'].rows[n]), None
        c = [x for x in s.enums.values() if n in x.cases]
        if len(c) > 1: raise TypeErr(f'`{n}` is a case of both ' + ' and '.join(f'`{x.a}`' for x in c))
        if c: v = Enum(n, c[0].cases.index(n)); return c[0], (lambda e: v), None
        hint = f'; this row has {", ".join(cur.t.a)}' if cur and cur.t.k == 'Rec' else ''
        raise TypeErr(f'unknown name `{n}`{hint}')
    def fld(s, t, n): return t.a[n]
    def getf(s, t, r, p, f):
        """field access on a non-optional value"""
        if t.k == 'Rec':
            if f not in t.a: raise TypeErr(f'no field `{f}`; this row has {", ".join(t.a)}')
            u = t.a[f]
            if u.k in ('Set', 'List') and p != '':
                u = SetT(u.a, u.keys, frozenset(pre(p, x) for x in u.det) if u.det and p is not None else None,
                         (u.via[0], pre(p, u.via[1])) if u.via and p is not None else None, k=u.k)
            return u, (lambda e: r(e).get(f)), None if p is None else pre(p, f)
        if t.k == 'Id':
            rt = s.rows[t.a]; tab = t.a
            if f not in rt.a: raise TypeErr(f'`{tab}` has no field `{f}`')
            q = None if p is None else (p if s.d['tables'][tab]['key'] == [f] else pre(p, f))
            u = rt.a[f]
            if u.k == 'Set': u = SetT(u.a, u.keys)
            return u, (lambda e: e['db'].idx[tab][r(e)].get(f)), q
        if t.k == 'Int' and f in ('days', 'hours', 'minutes'): return DUR, (lambda e: dt.timedelta(**{f: r(e)})), None
        raise TypeErr(f'`{show(t)}` has no field `{f}`')
    def num(s, t, what):
        if t.k not in ('Int', 'Decimal'): raise TypeErr(f'{what} needs a number, found `{show(t)}`')
    def want(s, t, u, what):
        if not same(t, u): raise TypeErr(f'{what} must be `{show(u)}`, found `{show(t)}`')

    def ck(s, e, sc):
        k = e[0]
        if k == 'lit': return e[1], (lambda _, v=e[2]: v), None
        if k == 'name': return s.name(e[1], sc)
        if k == 'some':
            t, r, _ = s.ck(e[1], sc); return Opt(t), (lambda v: Some(r(v))), None
        if k == 'get' and s.opt['fix'] and e[1] == ('name', 'db'):
            if e[2] not in s.rows: raise TypeErr(f'no table `{e[2]}`')
            return SetT(s.rows[e[2]], [s.d['tables'][e[2]]['key']]), (lambda v, n=e[2]: v['db'].rows[n]), None
        if k == 'get':
            t, r, p = s.ck(e[1], sc)
            if t.k == 'Loose':
                if not e[3]: raise TypeErr(f'the `{t.a}` row may be missing; use `?.{e[2]}`')
                r0, tab = r, t.a; t = Opt(IdT(tab)); r = lambda v: Some(q) if (q := r0(v)) in v['db'].idx[tab] else None; p = None
            if e[3]:
                if t.k != 'Opt': raise TypeErr(f'`?.{e[2]}` is only for options; use `.`')
                u, g, q = s.getf(t.a, lambda v: v['$o'], None, e[2])
                def run(v):
                    o = r(v)
                    if o is None: return None
                    x = g({**v, '$o': o.v}); return x if u.k == 'Opt' else Some(x)
                return (u if u.k == 'Opt' else Opt(u)), run, None if p is None else pre(p, e[2])
            if t.k == 'Opt': raise TypeErr(f'value may be `none`; use `?.{e[2]}`')
            return s.getf(t, r, p, e[2])
        if k == 'method': return s.builtin(e[2], [e[1]] + e[3], sc)
        if k == 'record':
            fs = [(n, *s.ck(x, sc)[:2]) for n, x in e[1]]
            return RecT({n: t for n, t, _ in fs}), (lambda v: Rec({n: r(v) for n, _, r in fs})), None
        if k == 'not':
            t, r, _ = s.ck(e[1], sc); s.want(t, BOOL, '`!`'); return BOOL, (lambda v: not r(v)), None
        if k == 'neg':
            t, r, _ = s.ck(e[1], sc); s.num(t, '`-`'); return t, (lambda v: ck(-r(v))), None
        if k == 'is':
            t, r, _ = s.ck(e[2], sc)
            if t.k != 'Opt': raise TypeErr(f'`is {e[1]}` needs an option, found `{show(t)}`')
            w = e[1] == 'some'; return BOOL, (lambda v: (r(v) is not None) == w), None
        if k == 'in':
            a, x, _ = s.ck(e[1], sc); b, y, _ = s.ck(e[2], sc)
            if b.k not in ('Set', 'List'): raise TypeErr(f'`in` needs a set on the right, found `{show(b)}`')
            if not join(a, b.a): raise TypeErr(f'cannot look for `{show(a)}` in `{show(b)}`')
            return BOOL, (lambda v: any(x(v) == q for q in y(v))), None
        if k == 'bin': return s.binop(e, sc)
        if k == 'if':
            c, f, _ = s.ck(e[1], sc); s.want(c, BOOL, '`if`'); a, x, _ = s.ck(e[2], sc); b, y, _ = s.ck(e[3], sc); j = join(a, b)
            if not j: raise TypeErr('`if` branches differ')
            return j, (lambda v: x(v) if f(v) else y(v)), None
        if k == 'match': return s.match(e, sc)
        if k == 'call': return s.call(e[1], [s.ck(a, sc) for a in e[2]]) if e[1] in s.d['fns'] else s.builtin(e[1], e[2], sc)
        if k == 'pipe': return s.pipe(e, sc)
        raise AssertionError(k)
    def binop(s, e, sc):
        o = e[1]; a, x, _ = s.ck(e[2], sc); b, y, _ = s.ck(e[3], sc)
        if o in ('&&', '||'):
            s.want(a, BOOL, f'`{o}`'); s.want(b, BOOL, f'`{o}`')
            return BOOL, ((lambda v: x(v) and y(v)) if o == '&&' else (lambda v: x(v) or y(v))), None
        if o in ('==', '!='):
            if not join(a, b): raise TypeErr(f'cannot compare `{show(a)}` with `{show(b)}`' + ('; wrap the value in `some(...)`' if 'Opt' in (a.k, b.k) else ''))
            return BOOL, (lambda v: (x(v) == y(v)) == (o == '==')), None
        if o in ('<', '>', '<=', '>='):
            if not join(a, b): raise TypeErr(f'cannot compare `{show(a)}` with `{show(b)}`')
            if a.k in ('Opt', 'Set', 'List', 'Rec'): raise TypeErr(f'`{show(a)}` has no `{o}`')
            f = {'<': lambda p, q: p < q, '>': lambda p, q: p > q, '<=': lambda p, q: p <= q, '>=': lambda p, q: p >= q}[o]
            return BOOL, (lambda v: f(order(x(v)), order(y(v)))), None
        if o == '??':
            if a.k != 'Opt': raise TypeErr('`??` needs an option on the left')
            j = join(a.a, b)
            if not j: raise TypeErr(f'default is `{show(b)}` but the value is `{show(a.a)}`')
            return j, (lambda v: y(v) if (q := x(v)) is None else q.v), None
        ks = (a.k, b.k)
        if o in '+-':
            if s.opt['fix'] and ks == ('Date', 'Duration') and not (e[3][0] == 'get' and e[3][2] == 'days'): raise TypeErr('a `Date` moves only by whole days; use an `Instant` for hours')
            if ks in (('Date', 'Duration'), ('Instant', 'Duration')): return a, (lambda v: x(v) + y(v) if o == '+' else x(v) - y(v)), None
            if o == '-' and ks in (('Date', 'Date'), ('Instant', 'Instant')): return DUR, (lambda v: x(v) - y(v)), None
            if ks == ('Text', 'Text') and o == '+': return TEXT, (lambda v: x(v) + y(v)), None
        s.num(a, f'`{o}`'); s.num(b, f'`{o}`'); j = join(a, b)
        if o == '/': return Opt(DEC), (lambda v: None if (q := y(v)) == 0 else Some(quotient(x(v), q))), None
        f = {'+': lambda p, q: p + q, '-': lambda p, q: p - q, '*': lambda p, q: p * q}[o]
        return j, (lambda v: ck(f(x(v), y(v)))), None
    def match(s, e, sc):
        t, r, _ = s.ck(e[1], sc); arms, tt = {}, NEVER
        cases = {'some', 'none'} if t.k == 'Opt' else set(t.cases) if t.k == 'Enum' else None
        if cases is None: raise TypeErr(f'cannot match on `{show(t)}`')
        for ps, body in e[2]:
            for n, b in ps:
                if n not in cases or n in arms: raise TypeErr(f'unexpected case `{n}`')
                if b: k = s.slot(); bt, br, _ = s.ck(body, sc + [Var(b, t.a, k)]); arms[n] = (lambda v, w, br=br, k=k: br({**v, k: w.v}))
                else: bt, br, _ = s.ck(body, sc); arms[n] = (lambda v, w, br=br: br(v))
                j = join(tt, bt)
                if not j: raise TypeErr(f'match arms differ: `{show(tt)}` and `{show(bt)}`')
                tt = j
        if cases - arms.keys(): raise TypeErr('match is missing ' + ', '.join(f'`{c}`' for c in sorted(cases - arms.keys())))
        def run(v):
            w = r(v); return arms['none' if w is None else 'some' if t.k == 'Opt' else w.n](v, w)
        return tt, run, None
    def builtin(s, n, args, sc):
        a = [s.ck(x, sc) for x in args]; ks = [x[0].k for x in a]; r = [x[1] for x in a]
        if n in ('month', 'year') and ks == ['Date']:
            return DATE, (lambda v: r[0](v).replace(day=1) if n == 'month' else r[0](v).replace(month=1, day=1)), None
        if n in ('lower', 'upper', 'trim') and ks == ['Text']:
            f = {'lower': str.lower, 'upper': str.upper, 'trim': str.strip}[n]; return TEXT, (lambda v: f(r[0](v))), None
        if n in ('contains', 'starts_with', 'ends_with', 'matches') and ks == ['Text', 'Text']:
            f = {'contains': lambda p, q: q in p, 'starts_with': str.startswith, 'ends_with': str.endswith, 'matches': lambda p, q: bool(re.search(q, p))}[n]
            return BOOL, (lambda v: f(r[0](v), r[1](v))), None
        if n == 'repeated' and len(args) == 1:
            s.num(a[0][0], '`repeated`'); return a[0][0], (lambda v: plain(r[0](v))), None
        if n == 'divide' and len(args) == 3:
            s.num(a[0][0], '`divide`'); s.num(a[1][0], '`divide`')
            k = args[2][2] if args[2][0] == 'lit' and args[2][1] == INT else None
            if k is None or not 0 <= k <= 30: raise TypeErr('the digits in `divide` must be a whole number from 0 to 30, written out')
            return Opt(DEC), (lambda v: None if (q := r[1](v)) == 0 else Some(quotient(r[0](v), q, k))), None
        if n == 'date' and ks == ['Instant', 'Text']: return DATE, (lambda v: r[0](v).astimezone(ZoneInfo(r[1](v))).date()), None
        raise TypeErr(f'no function `{n}` for ({", ".join(show(x[0]) for x in a)})')
    def fits(s, t, pt, fn, p):
        """argument type t against declared parameter type pt; returns the type to use in the body"""
        def go(t, w, where):
            if w[0] == 'name' and w[1] in s.rows:
                full = s.rows[w[1]]
                if t.k == 'Id' and t.a == w[1] and s.opt['deref_args']: return True
                if t.k != 'Rec': raise TypeErr(f'{where} must be a row of `{w[1]}`, found `{show(t)}`')
                if s.opt['need_all']:
                    for f in full.a:
                        if f not in t.a: raise TypeErr(f'{where} needs field `{f}`')
                for f in full.a:
                    if f in t.a and not same(t.a[f], full.a[f]): raise TypeErr(f'{where}: field `{f}` has the wrong type')
                return False
            if w[0] == 'rec':
                if t.k != 'Rec': raise TypeErr(f'{where} must be a record')
                for f, ft in w[1].items():
                    if f not in t.a: raise TypeErr(f'{where} needs field `{f}`')
                    go(t.a[f], ft, where)
                if not w[2] and set(t.a) - set(t.virt) - set(w[1]): raise TypeErr(f'{where} has extra fields')
                return False
            if w[0] in ('set', 'list'):
                if t.k != w[0].capitalize(): raise TypeErr(f'{where} must be a {w[0]}, found `{show(t)}`')
                go(t.a, w[1], where); return False
            u = s.ty(w)
            if not join(t, u) or (t.k == 'Decimal' and u.k == 'Int'): raise TypeErr(f'{where} must be `{show(u)}`, found `{show(t)}`')
            return False
        return go(t, pt, f'`{fn}`: `{p}`')
    def call(s, n, args):
        ps, body = s.d['fns'][n]
        if n in s.stack: raise TypeErr(f'`{n}` calls itself; recursion is not allowed')
        if len(ps) != len(args): raise TypeErr(f'`{n}` takes {len(ps)} arguments, got {len(args)}')
        sc, sl = [], []
        for (p, pt), (t, r, _) in zip(ps, args):
            if s.fits(t, pt, n, p):
                tab = t.a; t = s.rows[tab]; r = (lambda v, r=r, tab=tab: v['db'].idx[tab][r(v)])
            k = s.slot(); sc.append(Var(p, t, k)); sl.append((k, r))
        s.stack.append(n)
        try: t, b, _ = s.ck(body, sc)
        except TypeErr as x: raise TypeErr(f'in `{n}`: {x}') if not str(x).startswith('in `') else x
        finally: s.stack.pop()
        if t.k in ('Set', 'List'): t = SetT(t.a, t.keys, k=t.k)
        return t, (lambda v: b({'db': v['db'], 'param': v['param'], **{k: r(v) for k, r in sl}})), None

    def pipe(s, e, sc):
        t, r, _ = s.ck(e[1], sc); alias = e[2]
        if s.opt['opt_flatten'] and t.k == 'Opt': pass
        for st in e[3]: t, r = s.stage(st, t, r, sc, alias)
        return t, r, None
    def sub(s, t, sc, alias):
        k = s.slot(); row = Row(t.a, k); return k, sc + [row] + ([Var(alias, t.a, k, row)] if alias else [])
    def keyed(s, t, what):
        if not t.keys: raise TypeErr(f'KEY: `{what}` after the key was lost, so equal rows may have merged; keep the key or add `distinct`')
    def stage(s, st, t, r, sc, alias):
        k = st[0]
        if k == 'call':
            if st[1] not in s.d['fns']: raise TypeErr(f'unknown stage `{st[1]}`')
            a = [(t, r, None)] + [s.ck(x, sc) for x in st[2]]; u, g, _ = s.call(st[1], a); return u, g
        if t.k not in ('Set', 'List'): raise TypeErr(f'`{k if k != "agg" else st[1]}` needs a set or list, found `{show(t)}`')
        mk = RSet if t.k == 'Set' else RList
        like = lambda a, keys=t.keys, det=t.det, via=t.via: SetT(a, keys, det, via, k=t.k)
        sl, in_ = s.sub(t, sc, alias)
        if k == 'where':
            p, f, _ = s.ck(st[1], in_); s.want(p, BOOL, '`where`')
            return like(t.a), (lambda v: mk(x for x in r(v) if f({**v, sl: x})))
        if k in ('with', 'select', 'group', 'flatten', 'scan', 'lag') and t.a.k != 'Rec': raise TypeErr(f'`{k}` needs records')
        def ext(n, nt):
            if n in t.a.a: raise TypeErr(f'field `{n}` already exists')
            return RecT({**t.a.a, n: nt}, t.a.virt)
        if k == 'with':
            u, f, _ = s.ck(st[2], in_)
            return like(ext(st[1], u)), (lambda v: mk(Rec({**x.f, st[1]: f({**v, sl: x})}, x.v) for x in r(v)))
        if k == 'select':
            fs = [(n, *s.ck(x, in_)) for n, x in st[1]]
            def mp(p):
                for n, _, _, q in fs:
                    if q is None: continue
                    if q == p: return n
                    if q == '' or p.startswith(q + '.'): return n + '.' + (p if q == '' else p[len(q) + 1:])
            def mpall(ps): m = [mp(p) for p in ps]; return None if None in m else frozenset(m)
            keys = [m for m in map(mpall, t.keys) if m is not None]
            ft = {}
            for n, ty, _, _ in fs:
                if ty.k in ('Set', 'List'):
                    v = ty.via and mp(ty.via[1])
                    ty = SetT(ty.a, ty.keys, ty.det and mpall(ty.det), (ty.via[0], v) if v else None, k=ty.k)
                ft[n] = ty
            return like(RecT(ft), keys, t.det if keys else None, None), \
                (lambda v: mk(Rec({n: g(w) for n, _, g, _ in fs}) for x in r(v) for w in [{**v, sl: x}]))
        if k == 'group':
            if t.k != 'Set': raise TypeErr('`group` needs a set, not a list')
            u, f, p = s.ck(st[1], in_); n = st[2]
            if n == 'rows': raise TypeErr('a group key cannot be called `rows`')
            def run(v):
                g = {}
                for x in r(v): g.setdefault(f({**v, sl: x}), []).append(x)
                return RSet(Rec({n: q, 'rows': RSet(xs)}) for q, xs in g.items())
            rows = SetT(t.a, t.keys, None if s.strict else frozenset([n]), None if s.strict or not p else (p, n))
            return SetT(RecT({n: u, 'rows': rows}), [[n]]), run
        if k == 'flatten':
            if t.k != 'Set': raise TypeErr('`flatten` needs a set, not a list')
            u, f, p = s.ck(st[1], in_); n = st[2]
            if u.k == 'Opt' and s.opt['opt_flatten']:
                return like(ext(n, u.a), t.keys, None, None), (lambda v: RSet(Rec({**x.f, n: o.v}, x.v) for x in r(v) if (o := f({**v, sl: x})) is not None))
            if u.k != 'Set' and not (s.opt['fix'] and u.k == 'List'): raise TypeErr(f'`flatten` needs a set, found `{show(u)}`')
            keys = set()
            for a in t.keys:
                for b in u.keys:
                    c = frozenset(pre(n, x) for x in b)
                    if s.strict: keys.add(a | c); continue
                    c2 = (a - u.det if u.det and u.det <= a else a) | c; keys.add(c2)
                    if u.via:
                        q = pre(n, u.via[0])
                        if q in c2: keys.add((c2 - {q}) | {u.via[1]})
            return SetT(ext(n, u.a), keys), (lambda v: RSet(Rec({**x.f, n: y}, x.v) for x in r(v) for y in f({**v, sl: x})))
        if k == 'expand':
            tab = next((n for n, x in s.rows.items() if t.a is x), None)
            if t.k != 'Set' or not tab: raise TypeErr('`expand` starts from a set of stored rows, with no added or dropped fields')
            u, f, _ = s.ck(st[1], in_)
            if u.k != 'Set' or u.a is not t.a: raise TypeErr(f'`expand` must step to stored `{tab}` rows, found `{show(u)}`')
            lim = None
            if st[3]: lt, lim, _ = s.ck(st[3], sc); s.want(lt, INT, '`to`')
            n = st[2]; key = [s.d['tables'][tab]['key']]
            def run(v):
                seen = {x: 0 for x in r(v)}; new = list(seen); d = 0; top = lim(v) if lim else None
                while new and (top is None or d < top):
                    d += 1; nx = []
                    for x in new:
                        for y in f({**v, sl: x}):
                            if y not in seen: seen[y] = d; nx.append(y)
                    new = nx
                return RSet(Rec({**x.f, n: i}, x.v) if n else x for x, i in seen.items())
            return SetT(ext(n, INT) if n else t.a, key), run
        if k == 'distinct':
            if t.k != 'Set': raise TypeErr('`distinct` needs a set')
            keys = [[c for c in t.a.a if c not in t.a.virt]] if t.a.k == 'Rec' else t.keys
            return like(t.a, set(t.keys) | set(map(frozenset, keys))), r
        if k == 'setop':
            u, f, _ = s.ck(st[2], sc)
            if t.k != 'Set' or u.k != 'Set' or not same(t, u): raise TypeErr(f'`{st[1]}` needs two sets of the same type')
            if st[1] == 'union': return SetT(t.a), (lambda v: RSet([*r(v), *f(v)]))
            w = st[1] == 'intersect'
            def run(v): o = set(f(v)); return RSet(x for x in r(v) if (x in o) == w)
            return like(t.a), run
        if k == 'sort':
            ks = [(s.ck(x, in_), d) for x, d in st[1]]
            for (u, _, _), _ in ks:
                if u.k in ('Set', 'List', 'Rec'): raise TypeErr(f'cannot sort by `{show(u)}`')
            def run(v):
                xs = sorted(r(v), key=lambda x: (order(bare(x)), order(x)))
                for (_, f, _), d in reversed(ks): xs.sort(key=lambda x: order(f({**v, sl: x})), reverse=d)
                plain = lambda x: ([order(f({**v, sl: x})) for (_, f, _), _ in ks], bare(x))
                if any(plain(a) == plain(b) for a, b in zip(xs, xs[1:])): TIES.append(1)
                return RList(xs)
            return SetT(t.a, t.keys, t.det, t.via, k='List'), run
        if k in ('take', 'first', 'scan', 'lag') and t.k != 'List': raise TypeErr(f'`{k}` needs a sorted list; add `sort` first')
        if k == 'take':
            u, f, _ = s.ck(st[1], sc); s.want(u, INT, '`take`'); return like(t.a), (lambda v: RList(r(v)[:max(0, f(v))]))
        if k == 'first': return Opt(t.a), (lambda v: Some(x[0]) if (x := r(v)) else None)
        if k == 'lag':
            n = st[1]
            def run(v):
                xs = r(v); return RList(Rec({**x.f, n: Some(xs[i - 1]) if i else None}, x.v) for i, x in enumerate(xs))
            return like(ext(n, Opt(t.a))), run
        if k == 'scan':
            s.keyed(t, 'scan'); n = st[1]; a, f, _ = s.ck(st[2], sc); ext(n, a)
            for _ in range(2):
                ks_ = s.slot(); u, g, _ = s.ck(st[3], in_ + [Var(n, a, ks_)]); j = join(a, u)
                if not j: raise TypeErr(f'`scan` starts as `{show(a)}` but steps to `{show(u)}`')
                a = j
            def run(v):
                acc, out = f(v), []
                for x in r(v): acc = g({**v, sl: x, ks_: acc}); out.append(Rec({**x.f, n: acc}, x.v))
                return RList(out)
            return like(ext(n, a)), run
        if k == 'agg':
            a = st[1]
            if a in ('count', 'sum', 'avg'): s.keyed(t, a)
            if a == 'count': return INT, (lambda v: len(r(v)))
            if a == 'empty': return BOOL, (lambda v: len(r(v)) == 0)
            u, f, _ = s.ck(st[2], in_); vals = lambda v: [f({**v, sl: x}) for x in r(v)]
            if a in ('any', 'all'): s.want(u, BOOL, f'`{a}`'); g = any if a == 'any' else all; return BOOL, (lambda v: g(vals(v)))
            if a == 'sum': s.num(u, '`sum`'); return u, (lambda v: ck(sum(once(vals(v)), D(0) if u.k == 'Decimal' else 0)))
            if a == 'avg': s.num(u, '`avg`'); return Opt(DEC), (lambda v: Some(quotient(sum(x), len(x))) if (x := once(vals(v))) else None)
            if u.k in ('Opt', 'Set', 'List', 'Rec'): raise TypeErr(f'`{a}` needs plain values, found `{show(u)}`')
            g = min if a == 'min' else max; return Opt(u), (lambda v: Some(plain(g(x, key=order))) if (x := vals(v)) else None)
        raise AssertionError(k)

    # ---------- data ----------
    def load(s, data):
        db = DB(); db.rows, db.idx = {}, {}
        rev = {}
        for n, t in s.d['tables'].items():
            out, idx = [], {}
            for i, raw in enumerate(data.get(n, [])):
                f = {}
                for c, ty in s.rows[n].a.items():
                    if c in t['many']: continue
                    f[c] = i + 1 if ty.k == 'Auto' else conv(raw[c], ty)
                    if CELLS[0] and ty.k in ('Int', 'Decimal'): f[c] = (CellInt if ty.k == 'Int' else CellDec)(f[c])
                key = tuple(f[c] for c in t['key']); key = key[0] if len(key) == 1 else key
                if key in idx: raise DataError(f'`{n}`: rows {idx[key][1] + 1} and {i + 1} share the key {key!r}')
                rec = Rec(f); idx[key] = (rec, i); out.append(rec)
                rec.v = {m: (lambda ct=ct, via=via, key=key: rev.get((ct, via), {}).get(key, RSet(()))) for m, (ct, via) in t['many'].items()}
            db.rows[n] = RSet(out); db.idx[n] = {k: v[0] for k, v in idx.items()}
            if len(db.rows[n]) != len(out): raise AssertionError
        for n, t in s.d['tables'].items():
            for c, ty in s.rows[n].a.items():
                if c in t['many']: continue
                o = ty.k == 'Opt'; b = ty.a if o else ty
                if b.k not in ('Id', 'Loose') or (t['key'] == [c] and t['f'][c] == ('name', 'Id')): continue
                m = {}
                for x in db.rows[n]:
                    q = x.f[c]
                    if o:
                        if q is None: continue
                        q = q.v
                    if b.k == 'Id' and q not in db.idx[b.a]: raise DataError(f'`{n}.{c}` points at a missing `{b.a}` row')
                    m.setdefault(q, []).append(x)
                rev[(n, c)] = {q: RSet(xs) for q, xs in m.items()}
        return db
    def run(s, data, **params):
        db = data if isinstance(data, DB) else s.load(data); ps = {}
        for n, t, d in s.d['params']:
            if n in params: ps[n] = conv(params[n], s.params[n])
            elif d is not None: ps[n] = conv(s.ck(d, [])[1]({'param': {}, 'db': db}), s.params[n])
            else: raise DataError(f'missing parameter `{n}`')
        return s.run_({'db': db, 'param': ps})
class DB: pass
class CellInt(int): 'a stored number, which knows it is one, so adding it up twice can be noticed'
class CellDec(D): pass
CELLS, TWICE = [False], []
def once(vals):
    """notes when a total adds the very same stored number twice, which only `repeated` should do"""
    cells = [id(x) for x in vals if isinstance(x, (CellInt, CellDec))]
    if len(set(cells)) < len(cells): TWICE.append(1)
    return vals
def plain(x): return int(x) if isinstance(x, CellInt) else D(x) if isinstance(x, CellDec) else x
def conv(v, t):
    if t.k == 'Opt': return None if v is None else v if isinstance(v, Some) else Some(conv(v, t.a))
    if v is None: raise DataError(f'missing value for `{show(t)}`')
    if t.k == 'Set': return RSet(conv(x, t.a) for x in v)
    if t.k == 'Enum': return Enum(v, t.cases.index(v)) if isinstance(v, str) else v
    if t.k == 'Decimal': return D(v)
    if t.k == 'Date' and isinstance(v, str): return dt.date.fromisoformat(v)
    if t.k == 'Instant' and isinstance(v, str): return dt.datetime.fromisoformat(v.replace('Z', '+00:00'))
    return v

# ---------- soundness checks used by the fuzzer ----------
def at(x, p):
    for f in p.split('.'):
        if not isinstance(x, Rec): return ('deref', x, f)
        x = x.get(f)
    return x
def verify(v, t, path='result'):
    """law 7 (value has its type) and law 8 (claimed keys are unique)"""
    k = t.k
    if k in ('Set', 'List'):
        assert isinstance(v, RSet if k == 'Set' else RList), (path, k, v)
        for key in t.keys:
            seen = {}
            for x in v:
                q = tuple(at(x, p) for p in sorted(key))
                assert q not in seen, f'KEY UNSOUND {path}: {set(key)} repeated {q}'
                seen[q] = 1
        for x in v: verify(x, t.a, path + '[]')
    elif k == 'Rec':
        assert isinstance(v, Rec), path
        assert set(v.f) == set(t.a) - set(t.virt), (path, set(v.f), set(t.a), t.virt)
        for f in v.f: verify(v.f[f], t.a[f], path + '.' + f)
    elif k == 'Opt':
        if v is not None: assert isinstance(v, Some), (path, v); verify(v.v, t.a, path)
    else:
        ok = dict(Bool=bool, Int=int, Decimal=(int, D), Text=str, Date=dt.date, Instant=dt.datetime, Duration=dt.timedelta, Enum=Enum, Auto=int, Id=object, Loose=object)[k]
        assert isinstance(v, ok), (path, k, v)
