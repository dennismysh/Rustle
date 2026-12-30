"""Documents of every shape in MongoDB: odd types, paths, misfits, drafts and filters, compared with the same worked out here.
Usage: mongo.py ADDRESS [ROWS] [SEED]. Writes to databases that start with `test_`. Needs pymongo."""
import tempfile, uuid
import pymongo
from bson import Binary, Decimal128, Int64, ObjectId, Timestamp
from common import *

to = sys.argv[1]
n, r = int(sys.argv[2]) if len(sys.argv) > 2 else 400, random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 1)
client = pymongo.MongoClient(to, uuidRepresentation='standard')
RUSTLE = os.path.join(os.path.dirname(os.path.dirname(BATCH)), 'rustle')
client.drop_database('test_shapes')
db = client.test_shapes
base, _, options = to.partition('?')
PLACE = base.rstrip('/') + '/test_shapes' + ('?' + options if options else '')
bad = 0


def check(what, ok, more=''):
    global bad
    if not ok: bad += 1; print(f'WRONG: {what}\n  {str(more)[:900]}')


def ask(*queries): return rust([dict(src=q, data=PLACE, params={}) for q in queries])
def init(): return subprocess.run([RUSTLE, 'init', '--data', PLACE], capture_output=True, text=True)


# Fields of every type, some missing, and references by ObjectId, UUID and text.
users = [dict(_id=ObjectId(), name=r.choice(['Ann', 'Bo', '$x', 'é "q"', '']), u=uuid.UUID(int=r.getrandbits(128))) for _ in range(20)]
db.users.insert_many(users)
num = lambda x: r.choice([float(x), Decimal128(str(x))] + ([int(x), Int64(x)] if x == int(x) else []))
rows = []
for i in range(n):
    price, k = D(r.randint(-3000, 3000)) / D(100), r.randint(-3, 3)
    at = dt.datetime(2026, 1, 1) + dt.timedelta(milliseconds=r.randint(0, 5) * 43200000 + r.randint(0, 1))
    rows.append(dict(id=i, user=r.choice(users + [None]), price=price, k=k, at=at, day=dt.date(2026, 1, r.randint(1, 5)), ok=r.random() < .5,
                     city=r.choice(['Oslo', 'Bergen', None]), tags=[r.choice('ab') for _ in range(r.randint(0, 3))]))
docs = [dict(_id=x['id'], price=num(x['price']), k=num(D(x['k'])), at=x['at'], day=dt.datetime.combine(x['day'], dt.time()), ok=x['ok'],
             address={'city': x['city'], 'x': 1} if x['city'] or r.random() < .5 else r.choice([None, {}]), tags=x['tags'],
             **({'user_id': x['user']['_id'], 'peer': x['user']['u']} if x['user'] else r.choice([{}, {'user_id': None}]))) for x in rows]
db.orders.insert_many(docs)
SCHEMA = '''table users { key id: Text from "_id"  name: Text  u: Text  orders: many orders via user }
table orders { key id: Int from "_id"  user: users? from "user_id"  peer: Text?  price: Decimal  k: Int  at: Instant  day: Date  ok: Bool
  city: Text? from "address.city"  tags: Json }
'''
u = users[3]
tests = [('price < 0.1', lambda x: x['price'] < D('.1')), ('price >= 12.34', lambda x: x['price'] >= D('12.34')), ('k == 2', lambda x: x['k'] == 2),
         ('k > 1 || k < -2', lambda x: x['k'] > 1 or x['k'] < -2), ('ok', lambda x: x['ok']), ('!ok && k <= 0', lambda x: not x['ok'] and x['k'] <= 0),
         ('city == some("Oslo")', lambda x: x['city'] == 'Oslo'), ('city is none', lambda x: x['city'] is None), ('city != some("Oslo")', lambda x: x['city'] != 'Oslo'),
         ('at < @2026-01-02T00:00:00Z', lambda x: x['at'] < dt.datetime(2026, 1, 2)), ('at > @2026-01-01T12:00:00.0005Z', lambda x: x['at'] > dt.datetime(2026, 1, 1, 12, 0, 0, 500)),
         ('at == @2026-01-01T12:00:00Z', lambda x: x['at'] == dt.datetime(2026, 1, 1, 12)), ('day == @2026-01-03', lambda x: x['day'] == dt.date(2026, 1, 3)),
         ('day < @2026-01-03', lambda x: x['day'] < dt.date(2026, 1, 3)), (f'user?.id == some("{u["_id"]}")', lambda x: x['user'] is u),
         (f'peer == some("{u["u"]}")', lambda x: x['user'] is u), ('peer == some("nothing")', lambda x: False), ('user?.name == some("$x")', lambda x: x['user'] and x['user']['name'] == '$x'),
         ('user is none', lambda x: x['user'] is None), ('id == 7 || id == 9', lambda x: x['id'] in (7, 9)), ('(tags.items() | count) == 2', lambda x: len(x['tags']) == 2)]
for p in sorted({x['price'] for x in rows})[:40]: tests += [(f'price == {p}', lambda x, p=p: x['price'] == p), (f'price < {p}', lambda x, p=p: x['price'] < p), (f'price > {p}', lambda x, p=p: x['price'] > p)]
answers = ask(*[f'{SCHEMA}orders | where {q} | select {{ id, price, at, day, city, u: peer }} | sort id' for q, _ in tests])
for (q, f), a in zip(tests, answers):
    want = [dict(id=x['id'], price=x['price'], at=x['at'], day=x['day'].isoformat(), city=x['city'], u=x['user'] and str(x['user']['u'])) for x in rows if f(x)]
    got = a.get('rows')
    if got is not None: got = [{**x, 'price': D(str(x['price'])), 'at': dt.datetime.fromisoformat(x['at'].rstrip('Z'))} for x in got]
    check(q, got == want, a.get('error') or [(x, y) for x, y in zip(got, want) if x != y][:1] or (len(got), len(want)))
print(f'{len(tests)} filters on {n} documents')

# A draft reads everything back, and says what it can't.
db.misc.insert_many([dict(_id=f'm{i}', raw=Binary(b'xy'), sum=0.1 + 0.2, mix=r.choice([1, 'a']), nest={'d': dt.datetime(2026, 1, 1), 'o': ObjectId(), 'l': [Decimal128('1.50')]},
                          big=Int64(2**62), v=[r.random() for _ in range(16)], ts=Timestamp(1, 1)) for i in range(30)])
db.create_collection('cheap', viewOn='orders', pipeline=[{'$match': {'k': {'$lt': 0}}}])
db.create_collection('nothing')
draft = init()
for want in ['key _id: Id', 'user: users? from "user_id"', 'price: Decimal', 'k: Int', 'at: Instant', 'day: Instant  // always the start', 'ok: Bool', 'address: Json?  // with city, x', 'left out raw: holds raw bytes',
             'sum: Json  // some numbers are rounded', 'mix: Json', 'nest: Json', 'big: Int', 'v: Vector', 'ts: Json', 'table cheap', 'Left out nothing', 'orders: many orders via user']:
    check(f'the draft has {want}', want in draft.stdout, draft.stdout + draft.stderr)
a, b, c = ask(f'{draft.stdout}\nmisc | select {{ _id, big, d: nest.d.instant(), l: nest.l.at(0).decimal(2), s: sum.decimal(2), n: near(v, v), t: ts.instant() }}',
              f'{draft.stdout}\norders | select {{ _id, who: user?.name, price }}', f'{draft.stdout}\ncheap | count')
check('misc', len(a.get('rows', [])) == 30 and all(x['big'] == 2**62 and x['d'] == '2026-01-01T00:00:00Z' and x['t'] == '1970-01-01T00:00:01Z' and D(str(x['l'])) == D('1.5') and D(str(x['s'])) == D('.3') for x in a['rows']), a)
check('orders by the draft', sorted((x['_id'], x['who']) for x in b.get('rows', [])) == [(x['id'], x['user'] and x['user']['name']) for x in rows], b)
check('a view', c.get('rows') == [{'value': sum(x['k'] < 0 for x in rows)}] or c.get('rows') == [sum(x['k'] < 0 for x in rows)], c)

# One document that doesn't fit is found, wherever it is and whatever the query asks for.
for v in [Decimal128('0.00012'), Decimal128('12345678901234567890.5'), 0.0000125]:
    # More digits than the first documents have.
    db.orders.update_one({'_id': n - 1}, {'$set': {'price': v}})
    a, = ask(f'{SCHEMA}orders | sort id desc | take 1 | select {{ price }}')
    check(f'price {v}', [D(str(x['price'])) for x in a.get('rows', [])] == [D(str(v))], a)
odd = [('k', 1.5, 'whole number'), ('k', '7', 'whole number'), ('k', float('nan'), 'whole number'), ('k', float('inf'), 'whole number'), ('k', None, 'nothing in a required'), ('price', 'free', "isn't a number"),
       ('price', float('nan'), "isn't a plain decimal"), ('price', 1 / 3, 'rounded'), ('ok', 1, 'true or false'), ('at', '2026-01-01', 'a moment'), ('day', dt.datetime(2026, 1, 1, 1), 'a day'),
       ('address', {'city': 5}, 'text of the kind'), ('address', [{'city': 'Oslo'}], 'text of the kind'), ('peer', 'abc', 'text of the kind'), ('user_id', ObjectId(), "isn't in `users`"), ('user_id', 'x', 'text of the kind')]
for f, v, want in odd:
    old = db.orders.find_one({'_id': n - 1})
    db.orders.update_one({'_id': n - 1}, {'$set': {f: v}})
    a, = ask(f'{SCHEMA}orders | where id == 1 && k > 5 | select {{ this.id, this.user, peer, price, k, at, day, ok, city, tags, user?.name }}')
    check(f'{f} = {v!r}', want in a.get('error', ''), a)
    if 'user' not in want: check(f'{f} = {v!r} names the document', f'_id {n - 1}' in a.get('error', '') or f == 'price' and v != 'free', a)
    db.orders.replace_one({'_id': n - 1}, old)

# A collection larger than the sample: what only a few documents do still shows in the draft.
db.large.insert_many([dict(_id=i, a=i, b=str(i % 3), c=dt.datetime(2026, 1, 1)) for i in range(60000)])
db.large.update_one({'_id': 59999}, {'$set': {'a': 'x'}, '$unset': {'c': 1}})
text = init().stdout
check('a: Json in the draft', 'a: Json  //' in text and 'c: Instant?' in text, text)
check('the draft says it is a sample', 'large: drafted from 10000 of about 60000' in text, text)
a, b = ask('table large { key id: Id from "_id"  a: Int }\nlarge | count', 'table large { key id: Id from "_id"  b: Text }\nlarge | count')
check('a large misfit', '1 row has' in a.get('error', '') and '"x"' in a['error'], a)
check('a large count', 'rows' in b, b)
client.drop_database('test_shapes')
print('all right' if not bad else f'{bad} wrong')
sys.exit(bad > 0)
