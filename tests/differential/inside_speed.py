"""How long queries take inside Postgres: written by hand as SQL, by `rustle` as SQL and with its own engine,
and when it chooses. Also checks that all give the same rows. Needs the extension from `cargo pgrx install --release`.
Usage: DATABASE=postgresql://... inside_speed.py [orders] [bare]   `bare` leaves out the indexes on references"""
import json, os, statistics, sys, time
from decimal import Decimal
import psycopg
from psycopg.types.string import TextLoader

N = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
BARE = 'bare' in sys.argv
SETUP = f'''
DROP SCHEMA IF EXISTS speed CASCADE; CREATE SCHEMA speed; SET search_path = speed, public; SET client_min_messages = error;
CREATE EXTENSION IF NOT EXISTS rustle SCHEMA public;
CREATE TYPE status AS ENUM ('Placed', 'Paid', 'Shipped', 'Cancelled');
CREATE TABLE customers AS SELECT i::bigint AS id, 'c' || i AS name, CASE WHEN i % 5 > 0 THEN 'city' || i % 50 END AS city FROM generate_series(1, {N // 10}) i;
CREATE TABLE orders AS SELECT i::bigint AS id, CASE WHEN i % 10 > 0 THEN 1 + i::bigint * 7919 % {N // 10} END AS customer, date '2024-01-01' + (i::bigint * 31 % 700)::int AS placed,
  (enum_range(NULL::status))[1 + i % 4] AS status FROM generate_series(1, {N}) i;
CREATE TABLE order_items AS SELECT o.id AS "order", l::bigint AS line, (1 + (o.id + l) % 4)::bigint AS qty, (((o.id * l) % 5000) / 100.0)::numeric(12, 2) AS price FROM orders o, generate_series(1, 2) l;
CREATE TABLE payments AS SELECT o.id * 2 + p AS id, o.id AS "order", (((o.id * 3 + p) % 9000) / 100.0)::numeric(12, 2) AS amount FROM orders o, generate_series(0, 1) p WHERE o.id % 3 > 0;
ALTER TABLE customers ADD PRIMARY KEY (id), ALTER name SET NOT NULL;
ALTER TABLE orders ADD PRIMARY KEY (id), ADD FOREIGN KEY (customer) REFERENCES customers, ALTER placed SET NOT NULL, ALTER status SET NOT NULL;
ALTER TABLE order_items ADD PRIMARY KEY ("order", line), ADD FOREIGN KEY ("order") REFERENCES orders, ALTER qty SET NOT NULL, ALTER price SET NOT NULL;
ALTER TABLE payments ADD PRIMARY KEY (id), ADD FOREIGN KEY ("order") REFERENCES orders, ALTER "order" SET NOT NULL, ALTER amount SET NOT NULL;
{'' if BARE else 'CREATE INDEX ON orders (customer); CREATE INDEX ON payments ("order");'}'''
QUERIES = {
    'orders by status': ('orders | group status as s | select { s, n: rows | count }', 'select status s, count(*) n from orders group by 1'),
    'one order': ('param wanted: orders\norders | where id == wanted.id | select { id, name: customer?.name, paid: this.payments | sum(amount) }',
                  'select o.id, c.name, (select coalesce(sum(amount), 0) paid from payments where "order" = o.id) from orders o left join customers c on c.id = o.customer where o.id = 777'),
    'a day of orders, with sets': ('orders | where placed == @2024-03-01 | select { id, items: this.order_items | select { line, price } }',
                  'select id, (select json_agg(json_build_object(\'line\', line, \'price\', price)) items from order_items where "order" = o.id) from orders o where placed = date \'2024-03-01\''),
    'sales by month': ('order_items | group month(order.placed) as m | select { m, sales: rows | sum(qty * price) }',
                  'select date_trunc(\'month\', placed)::date m, sum(qty * price) sales from order_items join orders on id = "order" group by 1'),
    'sales by city': ('order_items | where order.status == Paid | group order.customer?.city as c | select { c, sales: rows | sum(qty * price), n: rows | count }',
                  'select city c, sum(qty * price) sales, count(*) n from order_items i join orders o on o.id = i."order" left join customers c on c.id = o.customer where status = \'Paid\' group by 1'),
    'paid and sold for every order': ('orders | select { id, paid: this.payments | sum(amount), sold: this.order_items | sum(qty * price) } | group paid < sold as less | select { less, n: rows | count }',
                  'select coalesce(paid, 0) < coalesce(sold, 0) less, count(*) n from orders o left join (select "order", sum(amount) paid from payments group by 1) p on p."order" = o.id '
                  'left join (select "order", sum(qty * price) sold from order_items group by 1) i on i."order" = o.id group by 1'),
    'ten best customers': ('customers | select { id, spent: this.orders | flatten this.order_items as i | sum(i.qty * i.price) } | sort spent desc | take 10',
                  'select c.id, coalesce(sum(qty * price), 0) spent from customers c left join orders o on o.customer = c.id left join order_items i on i."order" = o.id group by 1 order by 2 desc, 1 limit 10'),
}


def plain(x):
    if isinstance(x, dict): return tuple(sorted((k, plain(v)) for k, v in x.items()))
    if isinstance(x, list): return tuple(sorted(map(plain, x)))
    return Decimal(x).normalize() if isinstance(x, (int, Decimal)) and not isinstance(x, bool) else x


db = psycopg.connect(os.environ['DATABASE'], autocommit=True)
db.adapters.register_loader('json', TextLoader)
t0 = time.time()
db.execute(SETUP)
db.execute('VACUUM ANALYZE')
print(f'{N} orders in {time.time() - t0:.0f}s, {"without" if BARE else "with"} indexes on references; milliseconds, the middle of three runs')
db.execute("SET statement_timeout = '60s'")
print(f'{"":32}{"by hand":>10}{"postgres":>10}{"rustle":>10}{"auto":>10}')
bad = 0
for name, (q, sql) in QUERIES.items():
    times, answers = [], []
    for how in ['hand', 'postgres', 'rustle', 'auto']:
        ms = []
        for _ in range(3):
            t = time.time()
            try: rows = db.execute(f'SELECT row_to_json(x) FROM ({sql}) x' if how == 'hand' else 'SELECT * FROM rustle(%s, %s, engine => %s)', None if how == 'hand' else (q, json.dumps({'wanted': 777} if 'param' in q else {}), how)).fetchall()
            except psycopg.errors.QueryCanceled: ms = None; break
            ms.append((time.time() - t) * 1000)
            if ms[0] > 15000: break
        if ms is not None: answers.append(sorted((plain(json.loads(x, parse_float=Decimal)) for x, in rows), key=str))
        times.append(f'{statistics.median(ms):10.0f}' if ms else f'{"> 60000":>10}')
    same = all(a == answers[0] for a in answers)
    bad += not same
    print(f'{name:32}{"".join(times)}{"" if same else "   DIFFERENT"}', flush=True)
db.execute('DROP SCHEMA speed CASCADE')
sys.exit(bool(bad))
