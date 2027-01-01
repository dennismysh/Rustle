# Rustle

A typed relational query language. Queries are checked against a schema before they run, missing data is an
option type instead of NULL, and results can hold other results. [Apache DataFusion](https://datafusion.apache.org)
does the running.

```
orders
| where status == Paid
| select
  id
  customer: customer?.name ?? "Guest"
  total: items | sum(qty * price)
| sort total desc
| take 10
```

This is an early prototype.

## Try it

```
cargo run -- run tests/queries/16.rustle --schema examples/shop/schema.rustle --data examples/shop
```

`--data` is a folder with a `TABLE.csv`, `TABLE.json` or `TABLE.parquet` for each table, or a database (below). The result is a
table in a terminal, and otherwise one JSON object per row; [Get results out](#get-results-out) has the other forms.
A value that its column's type can't hold as it is, such as `1.5` for an `Int`, stops the query with its column's name.
So does a CSV value without its closing quote, with the line it starts on: it would swallow the rows that follow.
`rustle check` prints the type of a query without reading data, and `rustle explain` prints the plan.

An `Instant` counts microseconds. Digits after those, as in the nanoseconds of pandas, are cut off. A `Duration` in a
CSV or JSON file is a text such as `PT1.5S` or `P1DT2H`, or a whole number of microseconds.

A folder of files can be one table too: `orders/` or `orders.parquet/` with Parquet files, or `orders.csv/` with CSV files
that all have the same columns in the same order. Folders inside it count, and files whose names start with `.` or `_`
don't. A file that changes while a query reads it stops the query, since the answer could mix the old rows and the new.
`--no-check` lets that pass, for a log that never rests.

## Get results out

```
$ rustle run recent.rustle --schema examples/shop/schema.rustle --data examples/shop --format table
name  city    orders.status  orders.spent
────  ──────  ─────────────  ────────────
Bo    none    Paid                   0
              Cancelled             19.98
────  ──────  ─────────────  ────────────
Ann   Durham  Cancelled             32.99
              Shipped                7.5

2 rows
```

```
rustle run sales.rustle --out sales.csv        # or .parquet, .json; the ending says the format
rustle run sales.rustle --format csv | less    # table, json, csv or parquet, to standard output
```

- **Fields** stand in the order the query gives them, in every format and at every depth.
- **A table** is what a terminal gets. The rows of a set inside a row take a line each beside it. It shows the first 100 rows
  unless `--show 500` or `--show all` says otherwise. Text too long for the window ends in `…`, but a number is never cut.
- **CSV** spreads a record over columns such as `address.city`. It has no place for a set inside a row, so a query that
  gives one is refused before it runs. A missing value is an empty cell, and an empty text is `""`. Many readers, Rustle's
  own included, can't tell the two apart.
- **Parquet** keeps types, nested rows and all digits. `Json` is stored as text, and a `Duration` as microseconds. In
  CSV and JSON a `Duration` is text such as `PT5400S`, and Rustle reads that back.
- **A file** appears once it is whole: a query that fails leaves the old one as it was. `--out` replaces an existing file,
  but never one that holds a table of the schema, and it never adds a file to a folder that is one.

## Try it in a browser

```
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.131
playground/build.sh
python3 -m http.server -d target/playground
```

This makes a page with a query, its schema and its answer side by side, and nothing to install for whoever opens it. The
type and any mistake show while you type, with a button for the repair. Drop your own CSV or JSON files on it, and it drafts
their schema. The queries run in the page itself, with the same engine: files never leave the computer, and no server is
involved. `target/playground` is a folder of plain files, 7.4 MB to load, that any web server can hand out.

A page has one thread and less memory than a program, so it suits looking around in data up to about a million rows. It
can't read Parquet or databases, and has no `rustle ask` or `rustle why` yet.

## Write it in your editor

`rustle lsp` helps while you type, in any editor that speaks the
[Language Server Protocol](https://microsoft.github.io/language-server-protocol/):

- **Mistakes** are marked at once, one at a time, with a repair to click where there is one.
- **Completion** knows the rows at the cursor: their fields with types, the stages that fit them, your functions and
  metrics, and the cases of an enum after `status ==`. It works in a query that is only half written. Picking a field of
  a value that may be missing writes `?.` for you.
- **Hover** shows the type of a name, the fields of a table, and what the rows are after each stage.

It finds the schema by itself: the nearest `schema.rustle`, in the query's folder or one above it, or else the only file
there that declares tables. `rustle lsp --schema FILE` uses one schema for everything. It never opens the data.

**VS Code:** build the extension with [these four lines](editors/vscode/README.md). It adds colours too.

**Neovim**, in `init.lua`:

```lua
vim.filetype.add({ extension = { rustle = 'rustle' } })
vim.api.nvim_create_autocmd('FileType', {
  pattern = 'rustle',
  callback = function(a)
    vim.lsp.start({ name = 'rustle', cmd = { 'rustle', 'lsp' }, root_dir = vim.fs.dirname(a.file) })
  end,
})
```

Other editors need the same two things: files that end in `.rustle`, and the command `rustle lsp`.

## Start from the data you have

```
rustle init --data examples/shop > shop.rustle
```

`rustle init` drafts a schema for a folder of files or a database. It takes what a database declares: types, enums, keys
and references. It works out the rest from names and values:

```
table orders {
  key id: Id
  customer: customers? from "customer_id"
  status: Text  // only Cancelled, Paid, Placed, Shipped so far; could be an enum
  order_items: many order_items via order
}
```

A guess has to hold for all the data before it goes in. A key never repeats, and a reference finds its row or is marked
`loose`. A comment says where something was guessed, looks odd or was left out. Edit the draft as you like.

## Bring your SQL along

```
$ cat busy.sql
SELECT c.name, COUNT(o.id) AS orders, COALESCE(SUM(i.qty * i.price), 0) AS spent
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.id
LEFT JOIN order_items i ON i.order_id = o.id
WHERE c.city <> 'Boone' GROUP BY c.id

$ rustle from-sql busy.sql --schema examples/shop/schema.rustle
can't translate `COUNT(o.id)`: the join with `i` makes SQL count its values more than once, which is often a mistake. \
Write each total as a query of its own, in brackets after SELECT
```

Here SQL counts an order once for each of its items, which is hardly what was meant. Without that column, or with
`(SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id)` in its place, it becomes:

```
customers
| where city is some && city != some("Boone")
| select { name, spent: this.orders | flatten items as i | sum(i.qty * i.price), id }
```

`rustle from-sql` writes one `SELECT` as Rustle. Joins become references where the schema has them, `HAVING` becomes a
`where`, and what SQL does with NULL is spelled out. `--from postgres`, `mysql` or `sqlite` says whose SQL it is, since
they sort NULLs and match `LIKE` differently. The result always checks against the schema.

Where it can't mean quite the same, a comment at the top says so: a `sum` of nothing is 0 and not NULL, an id has to come
in as a parameter, and a key is added where rows would otherwise look the same. What it can't translate it refuses, with
the reason: recursion, `DENSE_RANK` and moving averages, less common functions for dates and text, and joins with a query
that gives a single row of totals. `ROW_NUMBER`, `RANK`, `LAG`, `LEAD`, running sums and totals with `OVER` do work.

## Query a database in place

```
export SHOP=postgres://me:secret@host/shop
rustle run QUERY.rustle --schema shop.rustle --data env:SHOP
```

`--data` also takes the address itself, `mysql://` and `mariadb://` addresses, and a SQLite file (`shop.db` or
`sqlite:FILE`). Repeat it to join tables from several places, such as a database and a folder of files.

Where the names differ, the schema says so. This works for files too:

```
table orders {
  key id: Id from "Order No"
  placed: Date
} from "sales.Order List"
```

- **Rustle only reads.** Each query runs in one read-only transaction, so it sees all tables of a database as they
  were at one moment. MySQL guarantees that for InnoDB tables.
- **Filters run in the database.** So do lookups by key: a query that starts from a few customers asks for the orders of
  those customers only. `rustle explain` prints the SQL. Rustle does the joins, totals, grouping and sorting itself, so
  a query that needs every row of a large table fetches every row, and the rows it fetches have to fit in memory.
- **Nothing is rounded.** Columns are read as whole numbers, exact decimals and text. A `float` or `double` column is
  refused; cast it to an exact type in a view. SQLite stores decimals as floats, so more than 15 digits are refused.
- **The database's own promises count.** Keys, references and required columns that it enforces aren't checked again.
  The others are, each time a query uses the table. `--no-check` skips that.
- Times without a zone are read as UTC.

## Run it inside Postgres

`postgres/` is an extension, so that anything that speaks SQL can ask in Rustle:

```
select * from rustle('orders | where status == Paid | select { id, total: this.order_items | sum(qty * price) }');
```

Each row comes as JSON. Rustle checks the query, so one with a mistake, or one that counts a value twice, stops before it
runs. Then Postgres runs it as SQL, or Rustle's own engine does, whichever suits it better. Both answer in the same
transaction, and with the permissions and row security of whoever asks.

Milliseconds for 1 million orders with 2 million items, on 4 cores (`tests/differential/inside_speed.py`):

| | SQL by hand | `postgres` | `rustle` | `auto` |
| --- | --- | --- | --- | --- |
| Orders by status | 47 | 66 | 88 | 57 |
| One order with its customer and payments | 1 | 13 | 19 | 13 |
| A day of orders, each with its items | 42 | 50 | 69 | 48 |
| Sales by month | 667 | 633 | 290 | 295 |
| Sales by city | 362 | 356 | 345 | 359 |
| Paid and sold for every order | 2156 | 2269 | 458 | 510 |
| Ten best customers | 1635 | 1447 | 546 | 498 |

```
cargo install cargo-pgrx --version 0.20.1 --locked
cargo pgrx init --pg16 "$(which pg_config)"
cd postgres && cargo pgrx install --release      # then, in the database: create extension rustle;
```

| | |
| --- | --- |
| `rustle(query, params, schema, engine)` | The rows of a query, as JSON. `params` is a JSON object |
| `rustle_sql(query, params, schema)` | The SQL that does it, with a column for each field: to look at, or for a view |
| `rustle_check(query, schema)` | The type of the answer, without reading data |
| `rustle_schema()` | The schema that queries are checked against |

- **The schema** is drafted from what Postgres itself says about the tables in the `search_path`: its types, keys and
  references. To write your own, put it in the table `rustle.saved`, or pass it along.
- **Only what Postgres promises counts.** Rustle reads no data to check it, so a field that can be NULL needs `?`, a key has
  to be one, and a reference without a foreign key has to be `loose`. Tables without a key are left out of the draft.
- **Totals take the quicker way.** Rustle writes the SQL with the totals of each row, and again with those of all keys at
  once, and takes the one that Postgres expects to cost less. `set rustle.totals = rows` or `groups` decides it instead.
- **The engine** is chosen for each query. `engine => 'postgres'` runs the query as SQL, which is best for a few rows that
  an index finds and for simple totals of one table. `engine => 'rustle'` has Postgres read the tables, and does the rest
  on threads of its own, which is best for joins and totals of many rows. By default Rustle takes its own engine when
  Postgres expects the SQL to cost more than `rustle.large` (50000), and when the SQL can't do what the query asks. If
  that needs too much memory, Postgres runs the query after all.
- **What Rustle's own engine uses:** `rustle.threads` (3) and `rustle.memory` (512 MB) limit each query, and about 100 MB
  come on top. It also checks what Postgres doesn't promise, by reading the data. A fault in Rustle ends only the query,
  as long as it is one that Rust can catch. After a real crash, or when the system runs out of memory, Postgres restarts
  all connections, as with any extension.
- **What the SQL can't do yet:** `expand`, vectors, `mentions`, groups by a set, a `scan` that does more than add, and
  row rules, for which Postgres has row security. Rustle's own engine takes these. A whole number that gets too large can
  also stop the query in a row that a filter drops. Tested on Postgres 16, in databases that use UTF8.

## Query MongoDB in place

```
rustle init --data mongodb://localhost/shop > shop.rustle
rustle run QUERY.rustle --schema shop.rustle --data mongodb://localhost/shop --data ./files
```

Collections are tables, and a path is a column. They join with Postgres tables, CSV files or anything else:

```
table orders {
  key id: Id from "_id"
  user: users? from "user_id"
  city: Text? from "address.city"
  lines: Json
}
```

- **The draft comes from a sample** of up to 10,000 documents of each collection. The server then checks its types against
  all the others. Only a name that the sample never had can be missing, and the draft says when that is possible.
- **Documents that don't match stop the query.** MongoDB counts them first, and the message says how many there are and
  names one: `` `orders.qty`: 3 rows have a value that isn't a whole number …, such as "7" in the document with _id 81 ``.
  That reads the whole collection for each query. `--no-check` skips it, and then a document that doesn't match can also
  go unnoticed when a filter runs in the database. A `Decimal` still has its digits counted first.
- **Filters run in the database,** and so do lookups by key, as [above](#query-a-database-in-place). `rustle explain`
  prints them. Joins, totals and sorting are Rustle's.
- **Types:** an `ObjectId` or UUID is an `Id` or a `Text`. A whole number can be stored as any type of number. A `Decimal`
  reads all of them, but not a double with more than 15 digits, which was rounded already; read that from `Json` with
  `.decimal(2)`. Inside `Json`, ids and moments are texts. Raw bytes can't be read.
- **One moment:** on a replica set, or on Atlas, a query sees all collections as they were at one moment (from MongoDB 5).
  A server on its own can't promise that.
- `mongodb+srv://` works too. The address has to end with the name of a database.

## Give a number one definition

```
metric revenue "Money from orders that were paid" =
  orders | where status == Paid || status == Shipped | sum(total(this))
metric average_order "Revenue per order" = divide(revenue, orders | count, 2)
```

A metric belongs in the schema file. It gives one value for the rows it measures, so the same definition works for a
month, a customer or everything:

```
orders | group month(placed) as m | select { m, sales: rows | revenue }
customers | select { name, sales: this.orders | revenue }
```

It only measures whole rows of its table, each once. After a `flatten` that repeats orders, `rows | revenue` is refused,
and so is a bare `revenue` beside other fields, which would be the same total in every row. The text in quotes is
optional. `rustle metrics --schema FILE` lists them, and an AI assistant is told to use them.

## Keep different numbers apart

An amount of money and a weight are both a `Decimal`, and adding them up is a mistake that looks fine. Give each a type
of its own in the schema:

```
type Money  = Decimal
type Weight = Decimal
table parcels { key id: Id  weight: Weight  postage: Money }
```

Then `postage + weight` doesn't check, and the message says why. `postage * 2`, `sum(postage)` and `postage + 1.50` are
still `Money`, `postage / postage` is a plain number, and `Decimal(postage)` takes the type off where that is what you
mean. It works for `Int`, `Decimal`, `Text`, `Date` and `Instant`. The data stays as it is, and so does the speed, because
the names are gone once a query has been checked.

## Show the days without sales

Grouping orders by day leaves out the days that had none. `every` starts from the days instead:

```
every 1.day from @2026-01-01 to @2026-01-31 as d
| select { day: d.start, sales: orders | where placed == d.start | revenue }
| sort day
```

It gives a row for each step, with its `start` and the start of the `next` one, so hours, weeks, months and years are
ranges: `where at >= h.start && at < h.next`. The ends are two Dates or two Instants, and can come from the data, as in
`every 1.hour from (visits | min(at)) to (visits | max(at))`. A step that starts on the last day given is included.
Months that start on the 31st end with shorter months and go back to the 31st after. Instants are split by UTC.

Any join to ranges like these is fast: on 2 million orders and 2,192 days it takes under 0.1 seconds, where comparing
every order with every day took 10 (`src/exec/within.rs`).

## Use JSON files as tables

```
$ cat visits.jsonl
{"id": 1, "page": "/menu", "user": {"name": "Ann", "address": {"city": "Durham"}}, "tags": ["new"]}
{"id": 2, "page": "/", "user": {"name": "Bo"}}
```

```
table visits {
  key id: Id
  page: Text
  name: Text from "user.name"
  city: Text? from "user.address.city"
  tags: Json?
}
```

A file is a list of objects, or one object after another, as in `.jsonl` and `.ndjson`. `rustle init` drafts the schema.

- **A path makes a column** of a value inside objects, and then it's like any other: it can be a key, a reference or
  required. What is under a list has many values; keep the list as `Json` and [flatten it](#read-json-whose-shape-varies).
- **Each object is checked.** A value that doesn't fit its column stops the query with the line it's on, and so does text
  that isn't JSON. Numbers keep their digits, and a number written as a text, such as `"12.50"`, can be a `Decimal`.
- **`null` and a name that isn't there** are both `none`. A name that the schema doesn't mention is passed over.
- Files are read in pieces, so they can be larger than memory. With one object on each line, several threads share the work.
- What `mongoexport` writes works too: `key id: Id from "_id.$oid"`. `rustle init` finds those.

## Read JSON whose shape varies

```
table events { key id: Id  who: people  data: Json }

events
| flatten data.lines.items() as line
| select { id, who.name, sku: line.value.sku.text(), qty: line.value.qty.int() ?? 1 }
```

Follow names into a `Json` field with `.`, then say which type to read: `.text()`, `.int()`, `.decimal(2)`, `.bool()`,
`.date()` or `.instant()`. The answer is an option, so a query has to say what happens where a value is missing or
doesn't fit. A name that isn't there is no error.

- **Numbers are exact.** They are read from the digits in the text. `.decimal(2)` rounds a half to the even digit and
  keeps 12 digits without a number. `.int()` takes `5`, `5.0` and `"5"`, but not `5.5`.
- **Lists and objects become rows** with `.items()` and `.entries()`, to flatten, filter and add up like any other rows.
- `.kind()` says what is there, `.get("first name")` follows an odd name, and `.at(0)` goes to a place in a list.
- **`Json` itself can't be compared, grouped or sorted,** since 1, 1.0 and "1" may or may not mean the same. Read a type
  first. `distinct` and `union` merge JSON only when it is written the same.
- It works for `json` and `jsonb` columns in databases, and for columns of text that hold JSON. Text that isn't JSON is
  an error when the table is first used. `rustle init` finds these columns by their type, and in CSV and SQLite by
  what they hold. Elsewhere it calls a column of text `Text`, which you can change.
- JSON is read again by each query. A value that many queries filter by is better off in a column of its own.

## Search by meaning

```
table docs { key id: Id  title: Text  kind: Text  embedding: Vector }

param question: Vector
docs
| sort near(embedding, question) - mentions(title, "return policy") * 0.1
| take 10
| select { id, title }
```

A `Vector` holds the numbers that an embedding model gives for a text or a picture. `near` measures how far apart two of
them point (cosine distance): 0 for the same direction, 1 for unrelated ones, 2 for opposite ones. It is an ordinary
number, so a search can have filters, joins, a best match for each group, or a bonus for exact words. `mentions(text, words)`
counts how many different words of the second text stand in the first.

```
rustle run search.rustle --schema docs.rustle --embed ./embed.sh --question "how do I send something back?"
```

- **Rustle makes no vectors of its own.** `--embed` names a command that gets the text on standard input and prints its
  vector, such as `[0.1, 0.2]`. It has to use the model that made the stored vectors. Without it, give the numbers.
- **The answer is exact.** Every row that passes the filters is measured, with no index that might miss one. That takes
  a while on many millions of rows, and with a database those vectors are all fetched first.
- Stored as a list of numbers in Parquet, as text like `[0.1, 0.2]` in CSV, SQLite and MySQL, and in Postgres as a `vector`
  of pgvector or an array of floats. `rustle init` finds them.
- Vectors are kept as 32-bit numbers, as models give them, and distances have 7 digits after the point.

## Ask an AI model about each row

A schema can say what a model should answer about each row, and which table holds the answers:

```
enum Mood { happy, angry, neither }
table reviews { key id: Id  title: Text  text: Text }
table moods { key review: reviews  mood: Mood  refund: Bool  product: Text? }

ask moods "How does the writer feel, do they want their money back, and which product is this about?" =
  reviews | select { review: id, title, text }
```

```
rustle ask reviews.rustle                                            # counts what there is to ask, and asks nothing
rustle ask reviews.rustle --model "python3 examples/ask_claude.py"   # asks, and saves moods.csv
```

A model can answer the same question in two ways, so a query never asks one. `rustle ask` does, and saves the answers.
From then on `moods` is a table like any other, and the same query gives the same result:

```
moods | where mood == angry | select { review.title, refund, product } | sort title
```

- **Nothing is asked twice.** Every answer is kept in `moods.asked.jsonl` as it arrives, under a fingerprint of what the
  model was sent. Only new rows, changed rows and a changed question are asked again. A run that is cut off goes on where
  it stopped, and going back to an earlier question is free. To ask everything again, move that file and `moods.csv` away.
- **Answers have to fit.** One that isn't a `Mood` gets a second try, and is then reported and left out of the table.
- **It doesn't get expensive by accident.** More than 1,000 questions need `--at-most N`; a small N tries out a question.
  After 10 failures in a row the run stops. An AI assistant that uses `rustle mcp` can read the answers, but not ask.
- **Rustle has no model of its own.** `--model` names a command that gets `{"question", "row", "answer"}` as JSON on
  standard input, where `answer` is a JSON Schema, and prints the answer as JSON. `examples/ask_claude.py` does this with
  Claude. The model sees the fields in `select`, but not the key.
- Everything is asked about, whatever rules say about who sees which rows. An answer is hidden along with its row, and a
  schema where it wouldn't be is refused.
- `moods.csv` is written anew each time, so keep corrections by hand in a table of their own.

## Test a query beside it

```
customers | select { name, paid: this.orders | where status == Paid | sum(total(this)) }

test "only paid orders count" {
  given customers = [{ id: 1, name: "Ann" }, { id: 2, name: "Bo" }]
  given orders = [
    { id: 1, customer: 1, status: Paid },
    { id: 2, customer: 1, status: Cancelled },
  ]
  given order_items = [
    { order: 1, line: 1, qty: 2, price: 1.50 },
    { order: 2, line: 1, qty: 9, price: 9.99 },
  ]
  expect [{ name: "Ann", paid: 3 }, { name: "Bo", paid: 1 }]
}
```

The last row is wrong on purpose:

```
$ rustle test customers.rustle --schema shop.rustle
customers.rustle
  FAILED  only paid orders count
    expected, but not in the result
      { name: "Bo", paid: 1 }
    in the result, but not expected
      { name: "Bo", paid: 0 }
1 of 1 test failed
```

A test gives a few rows and says what the query makes of them. It runs on those rows alone, in the same engine as real
data. A difference is printed the way a test writes it, so you can start with `expect []` and copy what comes out.

- **Leave out what doesn't matter.** A field left out of a row is `none` if it can be. If it can't, the test fails only
  when the query uses the field. A table that isn't given has no rows.
- **It gives anything a query depends on:** `given since = @2026-01-01` for a parameter and `given user.region = "EU"` for
  who is asking. A `given` outside a test counts for all of them, and can also stand in the schema.
- **Order counts only if the query sorts,** at every level of a nested result. `3` and `3.00` are the same decimal.
- **A test that no longer fits its query is a type error,** also in `rustle check` and `rustle run`, with its place.
- `rustle test` takes several files and passes over a schema. It ends with an error if a test fails, which is what a CI
  job looks at.

## Use the results in your code

```
$ rustle types sales.rustle customers.rustle --schema shop.rustle --to typescript > queries.ts
```

`rustle types` writes the type of what each query gives, so an editor completes its fields and a compiler finds the ones
that a changed query no longer has. It works from the queries alone and reads no data. For this query

```
param since: Date
customers | select { name, best: this.orders | where placed >= since | select { id, status, sales: total(this) } }
```

it writes, beside the enum `Status`:

```ts
export interface CustomersBest {
  id: number | string;
  status: Status;
  sales: number; // a decimal
}

/** A row of `customers.rustle`. */
export interface Customers {
  name: string;
  best: CustomersBest[];
}

/** The parameters of `customers.rustle`. */
export interface CustomersParams {
  since: string; // a date, such as 2026-01-31
}
```

- `--to python` writes dataclasses and a function for each query that reads a line of `rustle run`, as in
  `read_customers(line)`. Dates, times and decimals become `date`, `datetime` and `Decimal`. Don't name the file
  `types.py`, which Python has already.
- `--to rust` writes structs for serde, with the crates they need listed at the top. Reading a line is
  `serde_json::from_str::<Customers>(line)`. A decimal of more than 28 digits doesn't fit there, and reading it fails.
- An `Id` can be a number or a text, and only the data says which. Write `key id: Int` or `key id: Text` in the schema to
  settle it for the key and every reference to it.
- In TypeScript a decimal is a `number`, because that is what `JSON.parse` makes of it. It keeps about 15 digits.

## See where a number comes from

```
$ rustle why months.rustle sales month=2025-12-01 --schema shop.rustle
`sales` is 20.00, in the row with month: "2025-12-01", orders: 6

`sum` looked at 2 rows and gave 20.00:
{"id":17,"customer":9,"placed":"2025-12-11","status":"Paid","value":20.00}
{"id":13,"customer":null,"placed":"2025-12-30","status":"Paid","value":0.00}
```

Name the field, then enough values to pick one row of the result. Leave out what isn't needed: a result with one number
or one row speaks for itself, and an error lists the choices. A field inside a nested result has dots, as in
`why customers.rustle months.sales id=4 months.month=2025-12-01`. `none` stands for a missing value.

- **It shows the rows that the total really counted,** after every filter, reference and [rule](#decide-who-sees-which-rows).
  `value` is what a row gave the total. The rows that mattered most come first: the largest for a `sum`, the winner for `max`.
- **A number can have several parts.** `divide(revenue, orders | count, 2)` shows the rows of the sum and of the count.
- `--show 100` shows more than 20 rows of each, and `--json` prints one JSON object.

It can't look through `distinct`, `union`, `minus` and `intersect` yet, nor at a running total. It says so.

## Decide who sees which rows

```
asking user { region: Text  id: employees }

let my_regions = access | where person == user.id | select { region }

orders visible where region == user.region
customers visible where { region } in my_regions
```

A rule belongs in the schema file, one for each table that needs one. It applies to every query, however the query gets to
a row: by the table, through a reference, in a total, by a metric or in `expand`. Whoever starts Rustle says who is asking:

```
rustle run QUERY.rustle --schema shop.rustle --user.region EU --user.id 7
```

Without those values nothing runs, unless they are optional, as in `region: Text?`. A query can read `user.region` but
can't set it.

- **What is left still fits together.** A row whose required reference points at a hidden row is hidden too, so the items
  of a hidden order are gone. An optional reference to a hidden row reads as `none`, and a `loose` one finds nothing.
- **A rule sees everything,** also rows that other rules hide. It can use only what is defined above it in the schema,
  and no `param`, so nothing in a query can change what it means.
- **Two missing values don't match.** If nobody said what `user.region` is, `region == user.region` shows no rows, not
  those without a region. The same goes for `in`. Write `region is none` to show those. Elsewhere, and after `!`, `none`
  equals `none` as always, so `!(region == user.region)` doesn't show them either.
- **Totals count what can be seen.** `orders | count` gives a smaller number to someone who sees fewer orders.
- **It guards against the query, not against whoever holds the data.** Someone who can open the files, use the database's
  password or edit the schema can go around it. An error about broken data, such as a repeated key, can name a hidden key.
  In Rust, use `Program::compile_guarded` for a query you don't trust, and `Database::asking` to say who is asking.

A rule can't hide rows of a table whose required references lead back to the table itself.

## Limit what a run may use

```
rustle run QUERY.rustle --schema shop.rustle --max-time 30s --max-read 10GB --max-rows 1000 --memory 2GB
```

| Option | Stops a run |
| --- | --- |
| `--max-time` | after this long, connecting, planning, `--embed` and checking the data included |
| `--max-read` | before reading more than this from files, or after a database has sent more |
| `--max-rows` | after this many rows of the result, which are printed |

A run that is stopped fails with an error that names the limit. Postgres, MySQL, SQLite and MongoDB are given the same time limit,
so they stop working on the query too. `--max-read` counts the data that Rustle reads to check keys and references. It
can't count what a database reads on its own side to answer.

`rustle mcp` sets 30 seconds, 10 GB and 4 GB of memory unless you say otherwise. Time and data count for each query; the
memory is shared. `none` lifts a limit, as in `--max-time none`.

## Use it from an AI assistant

`rustle mcp` is a server for assistants that speak the [Model Context Protocol](https://modelcontextprotocol.io). Most
clients take a configuration like this:

```json
{
  "mcpServers": {
    "shop": {
      "command": "rustle",
      "args": ["mcp", "--schema", "/path/to/shop.rustle", "--data", "env:SHOP"],
      "env": { "SHOP": "postgres://reader:secret@host/shop" }
    }
  }
}
```

The assistant gets six tools: `guide` (how to write Rustle), `schema`, `check`, `explain`, `run` and `why`, which gives
the [rows behind a number](#see-where-a-number-comes-from). Without `--schema`,
the server drafts one when it starts. It only reads, only from the tables in the schema, and gives at most 1,000 rows at
a time. Each query has [limits](#limit-what-a-run-may-use). Rows that the assistant reads go to whoever runs its model, so leave out
of the schema what it shouldn't see, or hide some rows with [rules](#decide-who-sees-which-rows). The assistant can't change
who is asking: that is set where the server starts, as in `"args": ["mcp", "--user.region", "EU", …]`.

**The guide** is [docs/guide.md](docs/guide.md), about 2,200 words. `rustle guide` prints it, for an assistant without MCP.

**Mistakes come with a repair,** for people and for programs:

```
$ rustle check late.rustle --schema shop.rustle
syntax error at 2:16: unexpected `=` after the query
  fix: at 2:16, write `==` instead of `=`
```

`--json-errors` prints the same as JSON, with the `line`, `column`, `message`, `fix`, and the whole `corrected` query when
every mistake in it could be repaired. A repair is only offered after trying it: the query has to check with it, or get
further than before. It covers habits from SQL (`=`, `and`, `is null`, `'text'`, `limit`), misspelled names, missing
values and layout. Where two repairs would mean different things, it offers neither.

## How it works

| Folder | Job |
| --- | --- |
| `src/syntax` | Text to a syntax tree, including the optional indentation |
| `src/check` | Names, types, key tracking, and refusing totals that count a value twice |
| `src/core.rs` | What a checked query means, with no trace of syntax or engine |
| `src/plan` | Core to a DataFusion plan. Nested queries become grouped joins |
| `src/exec` | Checked arithmetic, grouping and joining in one step, joining to ranges, `expand`, and running within a memory limit |
| `src/problem.rs` | Errors as data, and finding a repair that works |
| `src/why.rs` | The rows behind a number, by rewriting the checked query to carry them along |
| `src/test.rs` | Tests beside a query |
| `src/sql` | Writing SQL queries as Rustle |
| `src/output.rs` | Results as CSV, Parquet and tables |
| `src/types.rs` | Types for other languages |
| `src/mcp.rs` | The server for AI assistants |
| `src/editor`, `src/lsp.rs` | Help while a query is being written, and the server that gives it to editors |
| `editors` | The extension for VS Code |
| `playground` | The page for browsers |
| `src/inside` | Checked queries as SQL, for the extension of Postgres |
| `postgres` | That extension |
| `src/store` | Opening files and database tables, checking the data, and drafting schemas |

- **Overflow never wraps.** Arithmetic that doesn't fit gives NULL, which no required value can otherwise be. The
  query stops if a row it needs holds one, and ignores it in rows it drops.
- **Division and `avg` give a Decimal with 12 digits after the point,** rounded half to even. Dividing by zero and
  averaging nothing give `none`. `divide(a, b, 30)` chooses the digits, from 0 to 30. All 38 digits a Decimal can hold
  are shared, so 30 after the point leaves 8 before it.
- **A total counts each value once.** After `orders | flatten items as i`, `sum(fee)` is a type error, because an
  order's fee now stands in one row per item. So is `order_items | sum(order.fee)`. Write `repeated(fee)` to mean it.
- **`expand` always finishes.** It remembers which keys it has reached, so a cycle ends and each row keeps its
  smallest depth. The links have to fit in memory.
- **Nested queries are grouped and joined in one step.** `group.rs` keeps one table of groups that all threads share,
  and outer rows look theirs up in place. Text keys are read as the short codes Parquet stores (`codes.rs`). When the
  outer rows are few, they are read first, and only rows with their keys after that (`keys.rs`). Groups that two parts of
  a query need are made once, and totals of all rows are worked out from those of their groups.
- **References that drop the most rows are followed first.** What the files say about themselves gives a guess at how
  many rows each one leaves (`odds.rs`), and the order they are written in doesn't matter (`order.rs`). The country of a
  customer is looked up once for each customer, not for each order.
- **No thread waits long for another.** Large Parquet files are read in parts that get smaller towards the end, and
  whichever thread is free takes the next one (`share.rs`).
- **Parquet filters run where they cost least.** Most run right after the rows are read, on decimals as narrow as the
  file keeps them (`late.rs`). When a filter looks like it drops nearly everything, going by what the file says about
  itself (`odds.rs`), the reader finds the rows first and skips the rest of the other columns.
- **A file is checked once.** The first query that uses a file checks its keys, references and required values, and later
  ones trust that until the file changes in size, time or place on the disk (`passed.rs`). What passed is kept in
  `~/.cache/rustle/checked`, as hashes; delete that folder to check everything again. Databases are checked every time.
- **`--memory` is a limit, not a wish.** Joins start in memory. If they don't fit, the query starts again with joins
  that sort on disk, then once more in fewer parts at a time, each time after the memory of the last try is back. The
  program itself needs 50 to 150 MB beside the limit, for its own code, for reading files and for rows on their way.
- **A set that many rows share is in memory once.** With `orders as o | select { id, all: products }`, rows carry the
  number of their set through joins, sorts and filters. The sets are written out at the end, for as many rows at a time
  as there is room for (`sets.rs`).
- **A row can hold everything.** For `{ all: orders }` the pieces are put together at the end, which needs their size
  again, so that is set aside before (`whole.rs`). Such a row takes up to half of `--memory`. Its JSON is written a piece
  at a time (`pieces.rs`).

## Not there yet

`matches`, `date` with a time zone, tables from `.json` files, sets as parameters, `scan` beyond a running total,
`union`, `minus` and `intersect` on rows that hold other sets, choosing between two sets with `if` or `match`,
answers from a model of type `Instant` or `Json`, and references to a table whose key has several fields. Each one stops with a message that says so.

## Tests

```
cargo test
cargo build --example batch
python3 tests/differential/spec_queries.py      # the spec's queries against the simulator and SQLite
python3 tests/differential/random_queries.py    # random queries against the simulator
python3 tests/differential/draft.py             # reads tables back through schemas from `rustle init`
python3 tests/differential/expand.py            # recursion on random graphs, some with cycles
python3 tests/differential/metrics.py           # metrics against their definitions written out
python3 tests/differential/why.py               # the rows behind a number against the simulator
python3 tests/differential/mongo.py mongodb://localhost 400 1   # odd documents, filters, misfits and drafts in MongoDB (needs pymongo)
python3 tests/differential/json_values.py 2000 1   # random JSON documents against Python's own parser
python3 tests/differential/vectors.py 300 1        # nearest rows against the same worked out in Python
python3 tests/differential/every.py 1000 1         # steps in time and rows by range, the same way
python3 tests/differential/ask.py 50 1             # a stand-in model that slips up, with runs killed halfway
python3 tests/differential/beside.py 400 1         # `rustle test` on right answers, wrong ones and missing fields
python3 tests/differential/languages.py 200 1      # `rustle types` and real rows, past tsc, mypy and cargo
python3 tests/differential/editor.py 100 1         # `rustle lsp` at every kind of name in random queries
python3 tests/differential/from_sql.py 1000 1      # `rustle from-sql`: random SQL against its translation; SERVER= asks Postgres or MySQL
python3 tests/differential/formats.py 1000 1       # CSV, Parquet and tables against the JSON of the same query (needs pyarrow)
python3 tests/differential/mcp_client.py        # the server through the official Python SDK (pip install mcp)
python3 tests/differential/named.py 1000 1      # named types: the same answers as plain ones, or a message with the name
python3 tests/differential/hidden.py 1000 1     # what hidden rows hold changes nothing that a query says
python3 tests/differential/twice.py 3000 1      # totals that count a stored number twice: refused, every one
RULES=1 python3 tests/differential/random_queries.py              # rules, against a shop without the hidden rows
JSON=1 python3 tests/differential/random_queries.py               # the same from JSON files, written in many ways
EAGER=1 PARQUET=1 python3 tests/differential/random_queries.py    # the same through the shortcuts for large tables
DATABASE=sqlite python3 tests/differential/random_queries.py      # the same from a database; common.py has the others
INSIDE=postgres DATABASE=postgresql://... python3 tests/differential/random_queries.py   # the same inside Postgres, after installing the extension (needs psycopg); INSIDE=rustle asks the other engine
DATABASE=postgresql://... python3 tests/differential/inside.py    # permissions, row security, odd types and refusals there
DATABASE=postgresql://... python3 tests/differential/inside_speed.py   # both engines there against SQL written by hand
WEB=1 python3 tests/differential/random_queries.py                # the same as a browser runs it, after playground/build.sh
node playground/test.mjs                        # the page itself, in Chromium (needs Playwright)
```

To compare speed with DuckDB, which also checks the answers on large data:

```
cargo build --release
python3 tests/differential/big_shop.py /tmp/shop 20000000
python3 tests/differential/speed.py /tmp/shop
```

On x86, `.cargo/config.toml` builds for processors with AVX2, which nearly all have had since 2013. It makes queries 10
to 15 percent faster. For an older one, build with `RUSTFLAGS="-C target-cpu=x86-64"`.

`tests/differential/simulator.py` is a slow and simple interpreter for the language, written before this one.

## License

Rustle is under the [MIT license](LICENSE).
