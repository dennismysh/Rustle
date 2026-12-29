"""Times Rustle against DuckDB on a large shop, and checks that both give the same answers.

usage: speed.py FOLDER [--runs 3] [--only TEXT] [--skip N] [--rustle BINARY], with FOLDER made by big_shop.py.
Rustle's times include starting the program and planning; DuckDB's only the query, on a connection that's already open."""
import argparse, json, os, subprocess, sys, tempfile, time
from decimal import Decimal as D
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SHOP = open(f'{ROOT}/examples/shop/schema.rustle').read()
PEOPLE = 'table employees { key id: Id manager: employees? reports: many employees via manager }\n'
T = '(select "order" o, sum(qty * price) t from order_items group by 1)'
QUERIES = {
    'lifetime spend': (
        'customers | select { id, s: this.orders | sum(total(this)) } | sum(s)',
        f'select sum(t) from orders join {T} on o = id where customer is not null'),
    'ten largest orders': (
        'orders | select { id, total: total(this) } | sort total desc | take 10',
        f'select o, t from {T} order by t desc, o limit 10'),
    'running total by day': (
        'orders | group placed | select { placed, sales: rows | sum(total(this)) } | sort placed | scan running = 0 then running + sales | select { running } | max(running)',
        f'select max(r) from (select sum(sum(t)) over (order by placed) r from orders join {T} on o = id group by placed)'),
    'underpaid orders': (
        'orders | where (this.payments | sum(amount)) < total(this) | count',
        f'select count(*) from {T} join (select "order" p, sum(amount) a from payments group by 1) on p = o where a < t'),
    'top 3 per category': (
        'products | group category | select { category, top: rows | select { sku, sold: items | sum(qty) } | sort sold desc | take 3 } | sort category',
        """select category, list({'sku': sku, 'sold': sold} order by sold desc, sku) from (select *, row_number() over (partition by category order by sold desc, sku) n
           from (select category, sku, sum(qty)::bigint sold from products join order_items on product = sku group by 1, 2)) where n <= 3 group by 1 order by 1"""),
    'several totals by product': (
        'order_items | group product.sku as p | select { p, n: rows | count, q: rows | sum(qty), top: rows | max(price), big: rows | where qty > 3 | sum(qty * price) } | sort p | take 5',
        'select product p, count(*), sum(qty)::bigint, max(price), sum(case when qty > 3 then qty * price else 0 end) from order_items group by 1 order by 1 limit 5'),
    'sales by category': (
        'order_items | group product.category as c | select { c, n: rows | count, s: rows | sum(qty * price) } | sort c',
        'select category, count(*), sum(qty * price) from order_items join products on product = sku group by 1 order by 1'),
    'spending in one city': (
        'customers | where city == some("c7") | select { id, s: this.orders | sum(total(this)) } | sum(s)',
        f"select sum(t) from customers c join orders o on o.customer = c.id join {T} on o = o.id where city = 'c7'"),
    'newest five thousand orders': (
        'orders | sort id desc | take 5000 | select { id, s: total(this) } | sum(s)',
        'select sum(qty * price) from order_items join (select id from orders order by id desc limit 5000) on "order" = id'),
    'orders by month and status': (
        'orders | group month(placed) as m | select { m, paid: rows | where status == Paid | count, shipped: rows | where status == Shipped | count, all: rows | count } | sort m',
        """select date_trunc('month', placed)::date::text m, count(*) filter (status = 'Paid'), count(*) filter (status = 'Shipped'), count(*) from orders group by 1 order by 1"""),
    'two million dearest lines': (
        'order_items | sort price desc, qty | take 2000000 | sum(qty * line)',
        'select sum(qty * line) from (select qty, line from order_items order by price desc, qty, line, "order" limit 2000000)'),
    'everyone under one manager': (
        'employees | where manager == some(id_of_boss) | expand reports as depth | select { id, depth } | max(depth)',
        'with recursive t(id, d) as (select id, 0 from employees where manager = 1 union all select e.id, d + 1 from employees e join t on e.manager = t.id) select max(d) from t'),
}

if __name__ == '__main__':
    a = argparse.ArgumentParser()
    a.add_argument('folder')
    a.add_argument('--runs', type=int, default=3)
    a.add_argument('--only', default='')
    a.add_argument('--rustle', default=f'{ROOT}/target/release/rustle')
    a.add_argument('--skip', type=int, default=0, help='leave out this many queries')
    a = a.parse_args()
    db, wrong = duckdb.connect(), 0
    for f in os.listdir(a.folder): db.execute(f"create view {f[:-8]} as from '{a.folder}/{f}'")
    print(f'{"best of " + str(a.runs):28} {"Rustle":>8} {"DuckDB":>8}')
    for name, (q, sql) in list(QUERIES.items())[a.skip:]:
        if a.only not in name: continue
        boss = 'employees' in q
        with tempfile.NamedTemporaryFile('w', suffix='.rustle') as f:
            f.write((PEOPLE + 'param id_of_boss: employees\n' if boss else SHOP) + q)
            f.flush()
            cmd = [a.rustle, 'run', f.name, '--data', a.folder, '--no-check'] + (['--id-of-boss', '1'] if boss else [])
            ours, theirs = [], []
            for _ in range(a.runs):
                t = time.time()
                p = subprocess.run(cmd, capture_output=True, text=True)
                ours.append(time.time() - t)
                t = time.time()
                want = db.execute(sql).fetchall()
                theirs.append(time.time() - t)
        got = [list(json.loads(x, parse_float=D).values()) for x in p.stdout.splitlines()]
        same = got == [list(x) for x in want]
        wrong += not same
        print(f'{name:28} {min(ours):7.2f}s {min(theirs):7.2f}s{"" if same else f"  DIFFERENT {str(got)[:200]} {str(want)[:200]} {p.stderr[:300]}"}', flush=True)
    sys.exit(wrong > 0)
