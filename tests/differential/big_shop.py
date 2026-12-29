"""Writes a large shop as Parquet with DuckDB. usage: big_shop.py FOLDER [orders]"""
import os, sys
import duckdb

out, n = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 2_000_000
os.makedirs(out, exist_ok=True)
d = duckdb.connect()
d.execute("set threads = 1; select setseed(0.5)")  # one thread, so the same data comes out every time
c = max(1, n // 10)
for t, q in {
    'customers': f"select range id, 'n' || (range % 1000) as name, case when random() < .5 then 'u' || range || '@x.io' end email, case when random() < .8 then 'c' || cast(random() * 200 as int) end city from range({c})",
    'products': "select 's' || range sku, 'p' || range as name, 'k' || (range % 50) category from range(5000)",
    'orders': f"select range id, case when random() < .9 then cast(floor(random() * {c}) as bigint) end customer, date '2020-01-01' + cast(random() * 2000 as int) placed, (['Placed', 'Paid', 'Shipped', 'Cancelled'])[1 + cast(floor(random() * 4) as int)] status from range({n})",
    'order_items': f"select o.range as order, l.range line, 's' || cast(floor(random() * 5000) as int) product, 1 + cast(random() * 4 as bigint) qty, cast(1 + random() * 90 as decimal(10, 2)) price from range({n}) o, range(3) l",
    'payments': f"select range id, range as order, cast(random() * 500 as decimal(10, 2)) amount from range({n})",
    'employees': f"select range id, case when range > 0 then cast(floor(random() * range) as bigint) end manager from range({n // 2})",
}.items():
    d.execute(f"copy ({q}) to '{out}/{t}.parquet'")
