"""What the extension in `postgres/` does around a query: permissions, row security, changes of the same transaction, odd
types, refusals, and `rustle_sql`, `rustle_check` and `rustle_schema`. The answers of queries are compared by the other
scripts with INSIDE set.
Usage: DATABASE=postgresql://... inside.py, with INSIDE=rustle for the other engine, or auto"""
import json, os, sys
from decimal import Decimal
import psycopg
from psycopg.types.string import TextLoader

SETUP = r'''
DROP SCHEMA IF EXISTS odd CASCADE; CREATE SCHEMA odd; SET search_path = odd, public;
CREATE EXTENSION IF NOT EXISTS rustle SCHEMA public;
CREATE TYPE mood AS ENUM ('Sad', 'Happy');
CREATE DOMAIN money2 AS numeric(12, 2);
CREATE TABLE people (id uuid PRIMARY KEY, "Full Name" text NOT NULL, mood mood NOT NULL, small smallint, mid int, tall money2,
  born date, seen timestamp, met timestamptz, notes jsonb, ok boolean NOT NULL, letter char(3));
CREATE TABLE visits (person uuid NOT NULL REFERENCES people, day date, n int NOT NULL, PRIMARY KEY (person, day));
CREATE TABLE strays (id int PRIMARY KEY, person uuid NOT NULL);
CREATE TABLE later (id int PRIMARY KEY, person uuid NOT NULL REFERENCES people DEFERRABLE INITIALLY DEFERRED);
CREATE TABLE bare (x int);
CREATE TABLE nodes (id int PRIMARY KEY, up int REFERENCES nodes);
INSERT INTO nodes VALUES (1, NULL), (2, 1), (3, 2), (4, 3), (5, NULL);
INSERT INTO people VALUES
  ('00000000-0000-0000-0000-00000000000a', 'Ann \ O''Neil', 'Happy', 1, 2, 3.50, '2024-02-29', '2024-01-01 10:00', '2024-01-01 10:00+02', '{"a": [1, null, 2.50]}', true, 'ab'),
  ('00000000-0000-0000-0000-00000000000b', 'Zoë', 'Sad', NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, NULL),
  ('00000000-0000-0000-0000-00000000000c', 'bob', 'Sad', -5, 7, 0.10, '1999-12-31', '1999-12-31 23:59:59.5', '1999-12-31 23:59:59.123456+00', '[]', true, 'abc');
INSERT INTO visits VALUES ('00000000-0000-0000-0000-00000000000a', '2024-01-01', 2), ('00000000-0000-0000-0000-00000000000a', '2024-01-02', 3),
  ('00000000-0000-0000-0000-00000000000c', '2024-01-01', 10);
INSERT INTO strays VALUES (1, '00000000-0000-0000-0000-00000000000a'), (2, '00000000-0000-0000-0000-0000000000ff');
INSERT INTO later VALUES (1, '00000000-0000-0000-0000-00000000000a');
INSERT INTO bare VALUES (1);
'''
PEOPLE = '''enum Mood { Sad, Happy }
table people { key id: Id  name: Text from "Full Name"  mood: Mood  ok: Bool  visits: many visits via person }
table visits { key (person, day)  person: people  day: Date  n: Int }
'''
ENGINE = os.environ.get('INSIDE', 'postgres')
bad = 0
one = lambda x: [dict(value=x)]


def check(what, got, want):
    global bad
    if got != want:
        bad += 1
        print(f'--- {what}\n  got    {got}\n  wanted {want}')


def main():
    db = psycopg.connect(os.environ['DATABASE'], autocommit=True)
    db.adapters.register_loader('json', TextLoader)
    db.execute(SETUP)

    def ask(q, schema=None, params={}, on=db):
        try:
            with on.transaction():
                return [json.loads(x) for x, in on.execute('SELECT * FROM rustle(%s, %s, %s, %s)', (q, json.dumps(params), schema, ENGINE)).fetchall()]
        except psycopg.Error as e:
            return f'{e.sqlstate} {e.diag.message_primary}'

    def error(what, got, code, words):
        check(what, isinstance(got, str) and got.startswith(code) and words in got or got, True)

    # The schema that Postgres' own catalogue gives.
    draft = db.execute('SELECT rustle_schema()').fetchone()[0]
    for want in ['enum Mood { Sad, Happy }', 'full_name: Text from "Full Name"', 'mood: Mood', 'small: Int?', 'tall: Decimal?', 'born: Date?',
                 'met: Instant?', 'seen: Instant?', 'notes: Json?', 'ok: Bool', 'person: people', 'visits: many visits via person', 'Left out bare']:
        check(f'the draft has {want}', want in draft or draft, True)
    a, b, c = (f'00000000-0000-0000-0000-00000000000{x}' for x in 'abc')
    check('every type', ask('people | sort id'), [
        dict(id=a, full_name="Ann \\ O'Neil", mood='Happy', small=1, mid=2, tall=3.5, born='2024-02-29', seen='2024-01-01T10:00:00Z',
             met='2024-01-01T08:00:00Z', notes={'a': [1, None, 2.5]}, ok=True, letter='ab'),
        dict(id=b, full_name='Zoë', mood='Sad', small=None, mid=None, tall=None, born=None, seen=None, met=None, notes=None, ok=False, letter=None),
        dict(id=c, full_name='bob', mood='Sad', small=-5, mid=7, tall=0.1, born='1999-12-31', seen='1999-12-31T23:59:59.500Z',
             met='1999-12-31T23:59:59.123456Z', notes=[], ok=True, letter='abc')])
    check('capitals first, by their codes', ask('people | sort full_name | select { full_name }'), [dict(full_name=x) for x in ["Ann \\ O'Neil", 'Zoë', 'bob']])
    check('small numbers that add up to large ones', ask('people | select { id, x: (small ?? 0) * 30000 * 100000 } | sort x | take 1'), [dict(id=c, x=-15000000000)])
    check('a set in a set', ask('people | where ok | select { name, n: this.visits | sum(n), days: this.visits | sort day | select { day } } | sort name', PEOPLE),
          [dict(name="Ann \\ O'Neil", n=5, days=[dict(day='2024-01-01'), dict(day='2024-01-02')]), dict(name='bob', n=10, days=[dict(day='2024-01-01')])])
    check('one value', ask('visits | sum(n)', PEOPLE), one(15))
    nasty = "'; DROP TABLE odd.bare; -- \\ \" $$ %s"
    check('text with all kinds of quotes', ask('param t: Text\npeople | sort id | take 1 | select { t, u: "' + nasty.replace('"', '') + '" }', PEOPLE, dict(t=nasty)), [dict(t=nasty, u=nasty.replace('"', ''))])
    check('a parameter that is a key', ask('param who: people\nwho.visits | count', PEOPLE, dict(who=a)), one(2))
    error('a parameter that no row has', ask('param who: people\nwho.visits | count', PEOPLE, dict(who=a[:-1] + 'f')), '23000', 'people')
    error('a parameter that is missing', ask('param n: Int\nvisits | where this.n > n', PEOPLE), '22023', 'n')
    error('parameters that are a list', ask('visits', PEOPLE, [1]), '22023', 'object')

    # Values of every size and sign, which Rustle's own engine reads the way Postgres keeps them.
    db.execute(r"""CREATE TYPE "odd mood" AS ENUM ('a''b', 'c\d', 'é'); CREATE DOMAIN tag AS varchar(20); CREATE DOMAIN nice AS mood;
        CREATE TABLE edges (id int PRIMARY KEY, loose numeric, wide numeric(38, 10), tiny numeric(4, 4), whole numeric(30, 0), key6 numeric(6, 0) NOT NULL, tag tag, "long" text, mood "odd mood", nice nice, far date, when_ timestamptz, ip inet);
        INSERT INTO edges SELECT i, r * sign, round(r * sign * 1e4, 10), round((r - trunc(r)) * sign * 0.99, 4), trunc(r * r), i * 900, 'tag ' || i, repeat(md5(i::text), i % 40 * i % 300), (enum_range(NULL::"odd mood"))[1 + i % 4], (enum_range(NULL::mood))[1 + i % 3],
          date '0001-01-01' + i * 700, timestamptz '1600-01-01 00:00:00.000001+00' + i * interval '19 days 1.5 seconds', ('10.0.0.' || i % 250)::inet
          FROM (SELECT i, (1 - i % 2 * 2) sign, round(('0.' || translate(md5(i::text), 'abcdef', '012345'))::numeric * ('1e' || i % 16)::numeric, i % 12) r FROM generate_series(1, 1000) i) x;
        INSERT INTO edges (id, key6) VALUES (0, 0), (1001, 1); INSERT INTO edges (id, loose, wide, tiny, whole, key6, tag) VALUES (1002, 0.00, -9999999999999999999999999999.9999999999, -0.0001, 10000, 999999, ''), (1003, 1e3, 1e-10, 0.9999, 1e29, -1, 'x')""")
    fields = ['loose', 'wide', 'tiny', 'whole', 'key6', 'tag', 'long', 'mood', 'nice', 'far', 'when_', 'ip']
    edges = 'table edges { key id: Int  loose: Decimal?  wide: Decimal?  tiny: Decimal?  whole: Decimal?  key6: Int  tag: Text?  long: Text?  mood: Text?  nice: Text?  far: Date?  when_: Instant?  ip: Text? }'
    same = lambda x: x.normalize() if isinstance(x, Decimal) else x
    exact = lambda t: [{k: same(Decimal(v) if isinstance(v, int) else v) for k, v in json.loads(x, parse_float=Decimal).items()} for x, in t]
    got = exact(db.execute('SELECT * FROM rustle(%s, %s, %s, %s)', ('edges | sort id', '{}', edges, ENGINE)).fetchall())
    want = exact(db.execute("""SELECT json_build_object('id', id, 'loose', loose, 'wide', wide, 'tiny', tiny, 'whole', whole, 'key6', key6, 'tag', tag, 'long', long, 'mood', mood, 'nice', nice,
        'far', far, 'when_', to_char(when_ AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'), 'ip', ip::text) FROM edges ORDER BY id""").fetchall())
    for g in got: g['when_'] = g['when_'] and (g['when_'].rstrip('Z') + ('' if '.' in g['when_'] else '.')).ljust(26, '0')
    wrong = [(f, g['id'], g[f], w[f]) for g, w in zip(got, want) for f in fields if g[f] != w[f]]
    check('values of all sizes', (len(got), wrong[:5]), (1004, []))
    for m in ["a'b", 'c\\d', 'é', 'none']:
        n = db.execute('SELECT count(*) FROM edges WHERE mood::text = %s', (m,)).fetchone()[0]
        check(f'an enum that is {m}', ask('param m: Text\nedges | where mood == some(m) | count', edges, dict(m=m)), one(n))
    check('an enum by name', ask('edges | where nice == some("Sad") | count', edges), one(333))
    for what, sql in [('a date', "far = 'infinity'"), ('a moment', "when_ = '-infinity'"), ('a number', "loose = 'NaN'")]:
        if ENGINE != 'rustle': break
        with db.transaction(force_rollback=True):
            db.execute(f'UPDATE edges SET {sql} WHERE id = 500')
            error(f'{what} that has no value here', ask('edges | sort id', edges), '23000', sql.split()[0])

    # What it refuses.
    error('a mistake', ask('people | select { nam }', PEOPLE), '42804', 'nam')
    error('a mistake in grammar', ask('people | | count', PEOPLE), '42601', '')
    error('double counting', ask('people | flatten visits as v | sum(v.person.visits | sum(n))', PEOPLE), '42804', '')
    error('a table that is not there', ask('ghosts', 'table ghosts { key id: Id }'), '', 'ghosts')
    error('a column that can be missing', ask('people', 'table people { key id: Id  mid: Int }'), '', 'mid')
    error('an enum without all its cases', ask('people', 'enum Mood { Happy }\ntable people { key id: Id  mood: Mood }'), '', 'mood')
    # Postgres answers only if it promises all that the schema says. Rustle's own engine reads the data to find out.
    own = ENGINE == 'rustle'
    error('a key that is not one', ask('people', 'table people { key mood: Text }'), '', 'more than one row' if own else 'mood')
    loose = lambda how: f'table people {{ key id: Id  ok: Bool }}\ntable strays {{ key id: Id  person: {how}people }}'
    error('a reference that nothing promises', ask('strays | select { person.ok }', loose('')), '', 'loose')
    check('a loose reference', ask('strays | sort id | select { id, ok: person?.ok }', loose('loose ')), [dict(id=1, ok=True), dict(id=2, ok=None)])
    if not own: error('a reference that is checked later', ask('later | select { person.ok }', loose('').replace('strays', 'later')), '', 'later')
    check('so the draft says it is loose', ask('later | select { id, ok: person?.ok }'), [dict(id=1, ok=True)])

    with db.transaction(force_rollback=True):
        for totals in ['rows', 'groups', 'auto']:
            db.execute(f'SET LOCAL rustle.totals = {totals}')
            check(f'totals by {totals}', ask('people | select { name, n: this.visits | count, t: this.visits | sum(n), m: this.visits | max(n), none: this.visits | empty } | sort name', PEOPLE),
                  [dict(name="Ann \\ O'Neil", n=2, t=5, m=3, none=False), dict(name='Zoë', n=0, t=0, m=None, none=True), dict(name='bob', n=1, t=10, m=10, none=False)])

    grow = ask('param top: nodes\nnodes | where up == some(top) | expand below | select { id } | sort id', 'table nodes { key id: Id  up: nodes?  below: many nodes via up }', dict(top=1))
    if own: check('a tree', grow, [dict(id=2), dict(id=3), dict(id=4)])
    elif ENGINE == 'postgres': error('a tree', grow, '0A000', 'expand')
    else: check('a tree, which only the other engine can do', grow, [dict(id=2), dict(id=3), dict(id=4)])

    # Rules on rows, which hide them from every query or stop it.
    got = ask('visits | sum(n)', PEOPLE + 'visits visible where n < 10\n')
    if ENGINE == 'postgres': error('a rule on rows', got, '0A000', '')
    else: check('a rule on rows', got, one(5))

    # Too little memory for Rustle's own engine.
    with db.transaction(force_rollback=True):
        db.execute("SET LOCAL rustle.memory = '64MB'; SET LOCAL rustle.large = 0")
        db.execute('CREATE TABLE heavy AS SELECT i AS id, md5(i::text) || md5((i + 1)::text) AS t FROM generate_series(1, 1200000) i; ALTER TABLE heavy ADD PRIMARY KEY (id), ALTER t SET NOT NULL')
        got = ask('heavy | group id > 0 as k | select { k, all: rows | sort id | select { t } }', 'table heavy { key id: Int  t: Text }')
        if own: error('too little memory', got, '53000', '64 MB')
        else: check('Postgres takes over', (got[0]['k'], len(got[0]['all'])), (True, 1200000))

    # It is part of the transaction, and ends where that wants.
    with db.transaction(force_rollback=True):
        db.execute("UPDATE visits SET n = 100 WHERE n = 10")
        check('changes of the same transaction', ask('visits | max(n)', PEOPLE), one(100))
    check('which are gone after it', ask('visits | max(n)', PEOPLE), one(10))
    with db.transaction(force_rollback=True):
        db.execute('CREATE TABLE deep AS SELECT i AS id, i % 7 AS k FROM generate_series(1, 20000) i; ALTER TABLE deep ADD PRIMARY KEY (id), ALTER k SET NOT NULL')
        db.execute("SET LOCAL statement_timeout = '300ms'")
        error('a time limit', ask('deep as a | select { id, n: deep | where k * a.k > id | count } | sum(n)', 'table deep { key id: Id  k: Int }'.replace('id: Id', 'id: Int')), '57014', '')
    with db.transaction(force_rollback=True):
        call = "SELECT * FROM rustle('visits | count', schema => %s, engine => %s)"
        db.execute('CREATE TABLE much AS SELECT i AS id, repeat(i::text, 20) AS t FROM generate_series(1, 100000) i; ALTER TABLE much ADD PRIMARY KEY (id)')
        much = 'table much { key id: Int  t: Text? }'
        psycopg.ClientCursor(db).execute("DECLARE few CURSOR FOR SELECT r.r ->> 'id' FROM rustle('much | sort id', schema => %s, engine => %s) r(r)", (much, ENGINE))
        check('the first rows of many', db.execute('FETCH 2 FROM few').fetchall(), [('1',), ('2',)])
        check('another query before the rest', [json.loads(x) for x, in db.execute(call, (PEOPLE, ENGINE)).fetchall()], one(3))
        db.execute('CLOSE few')
        two = "SELECT count(*) FROM (SELECT rustle('much', schema => %s, engine => %s), rustle('much', schema => %s, engine => %s)) x"
        check('two at the same time', db.execute(two, (much, ENGINE) * 2).fetchall(), [(100000,)])
        check('only one row wanted', db.execute("SELECT (rustle('much | sort id', schema => %s, engine => %s) ->> 'id')::int LIMIT 1", (much, ENGINE)).fetchall(), [(1,)])
        db.execute("""CREATE FUNCTION careful(q text, s text, e text) RETURNS text LANGUAGE plpgsql AS
            $$ BEGIN RETURN (SELECT count(*) FROM rustle(q, schema => s, engine => e)); EXCEPTION WHEN others THEN RETURN 'caught ' || sqlstate; END $$""")
        check('mistakes that are caught', db.execute('SELECT careful(q, %s, %s) FROM unnest(%s::text[]) q', (much, ENGINE, ['much | where id > 9223372036854775807 - id + id * 100000000000000', 'much |', 'much'])).fetchall(),
              [('caught 22003',), ('caught 42601',), ('100000',)])
    check('and then it goes on', ask('visits | count', PEOPLE), one(3))

    # It reads as the person who asks.
    db.execute("""DROP ROLE IF EXISTS rustle_guest; CREATE ROLE rustle_guest; GRANT USAGE ON SCHEMA odd TO rustle_guest;
        GRANT SELECT ON people TO rustle_guest; ALTER TABLE people ENABLE ROW LEVEL SECURITY; CREATE POLICY only_ok ON people USING (ok)""")
    with db.transaction(force_rollback=True):
        db.execute('SET LOCAL ROLE rustle_guest')
        check('row security', ask('people | select { id } | sort id', 'table people { key id: Id }'), [dict(id=a), dict(id=c)])
        error('a table it may not read', ask('visits | count', 'table visits { key (person, day)  person: Text  day: Date  n: Int }'), '42501', 'visits')
    db.execute('ALTER TABLE people DISABLE ROW LEVEL SECURITY; DROP OWNED BY rustle_guest; DROP ROLE rustle_guest')

    # The same as SQL, with columns.
    sql = lambda q, schema=PEOPLE: db.execute('SELECT rustle_sql(%s, schema => %s)', (q, schema)).fetchone()[0]
    db.execute('CREATE VIEW busy AS ' + sql('people | select { name, mood, total: this.visits | sum(n), days: this.visits | sort day | select { day } } | where total > 5'))
    rows = db.execute('SELECT name, mood, total + 1, days FROM busy').fetchall()
    check('a view', rows, [('bob', 'Sad', 11, '[{"day" : "2024-01-01"}]')])
    check('the type of an answer', db.execute("SELECT rustle_check('people | group mood as m | select { m, n: rows | count }', %s)", (PEOPLE,)).fetchone()[0], '{ { m: Mood, n: Int } }')
    db.execute('INSERT INTO rustle.saved (schema) VALUES (%s)', (PEOPLE,))
    check('a saved schema', ask('people | where ok | count'), one(2))
    db.execute('DELETE FROM rustle.saved; DROP SCHEMA odd CASCADE')
    print(f'{bad} wrong' if bad else 'all as it should be')
    sys.exit(bool(bad))


main()
