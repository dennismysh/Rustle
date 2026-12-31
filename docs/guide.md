# Writing Rustle

Rustle is a typed query language. It only reads. A query starts from a table and passes its rows through stages, each
after a `|`. The schema below is used throughout.

```rustle schema
enum Status { Placed, Paid, Shipped, Cancelled }
table customers {
  key id: Id
  name:   Text
  city:   Text?                     // `?`: the value may be missing
  orders: many orders via customer  // the rows of `orders` whose `customer` is this one
}
table products    { key sku: Text  name: Text  category: Text }
table orders {
  key id: Id
  customer: customers?              // a reference to a row, not a number
  placed:   Date
  status:   Status
  items:    many order_items via order
}
table order_items { key (order, line)  order: orders  line: Int  product: products  qty: Int  price: Decimal }
```

## Stages

```rustle
orders
| where status == Paid && placed >= @2026-01-31
| select {
    id,
    who: customer?.name ?? "Guest",
    total: items | sum(qty * price)
  }
| sort total desc, id
| take 10
```

| Stage | Result |
| --- | --- |
| `where condition` | the rows that pass |
| `select { id, total: … }` | records with only these fields; a computed field needs a name |
| `with total = …` | the same rows with one more field |
| `group status` or `group month(placed) as m` | one record per value: the key, and `rows`, the set of its rows |
| `sort a desc, b` then `take 5` or `first` | a list; `first` gives an option; both need a `sort` before them |
| `skip 20` | a sorted list without its first rows, so `skip 20 \| take 10` is the third page of 10 |
| `number as n`, `rank as r` | the row's place in a sorted list, from 1; with `rank`, rows that sort the same share a place: 1, 2, 2, 4 |
| `distinct` | each value once; of a list, the set of its rows, which can be grouped or joined again |
| `flatten items as i` | one row per item, with the item in `i`; on a `loose` or optional reference, the row it finds |
| `a \| union b`, `minus`, `intersect` | sets of the same type; a field can be `none` throughout one side of a `union` |
| `count`, `empty`, `sum(x)`, `avg(x)`, `min(x)`, `max(x)`, `any(c)`, `all(c)` | one value |
| `scan r = 0 then r + x` | running total over a sorted list; `lag as prev` adds the row before, as an option |
| `expand reports as depth to 5` | the rows, the rows they lead to, and so on; it ends even on a cycle |

## There are no joins

Follow a reference with `.`, and a `many` field for the rows on the other side. A field is a query like any other.

```rustle
order_items | where product.category == "Coffee" | select { order, line, city: order.customer?.city }
```

```rustle
customers | select { id, name, paid: this.orders | where status == Paid | count }
```

`orders` is both a table and a field of `customers`, so the field is written `this.orders` and the table `db.orders`.
Rows with no match stay, with a count of 0 or an empty set. To drop them, say so: `| where !(this.orders | empty)`.

Without a reference between them, name the outer row with `as` and compare:

```rustle
customers as a | select { id, neighbours: customers | where city is some && city == a.city && id != a.id | count }
```

## Totals

An aggregate is a stage, so it follows the set it adds up. After `group`, that set is `rows`.

```rustle
orders
| group status
| select { status, n: rows | count, newest: rows | max(placed) }
| where n > 2
```

```rustle
order_items
| group product.category as category
| select {
    category,
    sales: rows | sum(qty * price),
    top: rows | group product as p | select { p, sold: rows | sum(qty) } | sort sold desc | take 3
  }
```

- Results can hold sets and lists, as `top` does. That replaces most window functions.
- `where` after `group` does what `having` does.
- To give each row its place in its group, sort inside the group and unfold it again:
  `products | group category | flatten (rows | sort name | rank as place) as r | select { r.sku, category, r.place }`.
- A total that would count a value more than once is an error, as in `order_items | sum(order.fee)`. Add it up from the
  table that has it once, here `orders`. Write `repeated(x)` only if counting it many times is what you mean.
- `sum` of nothing is 0. `avg`, `min` and `max` of nothing are `none`.

A group exists only where there are rows. To show days or months without any as zero, start from the steps in time:

```rustle
every 1.month from @2026-01-01 to @2026-12-31 as m
| select { month: m.start, sold: orders | where placed >= m.start && placed < m.next | count }
| sort month
```

Each row holds the `start` of a step and of the `next` one, up to a step that starts on the last day given. Steps are
`minutes`, `hours`, `days`, `weeks`, `months` or `years`, and the ends two Dates or two Instants. For the data's own
ends, write `(orders | min(placed))`. For every day of every customer, name the pairs:
`(customers as c | flatten every 1.day from … to … as d) as r | select { r.name, r.d.start, … }`.

## Metrics

A metric is a number with one agreed definition, usually kept in the schema. If the schema has one for what you need, use
it instead of writing the formula again. It is a stage that measures rows of its own table.

```rustle
metric revenue "Money from orders that were paid" = orders | where status == Paid || status == Shipped
  | flatten items as i | sum(i.qty * i.price)
metric order_count = orders | count
metric average_order "Revenue per order" = divide(revenue, order_count, 2)

orders | group month(placed) as m | select { m, sales: rows | revenue, each: rows | average_order } | sort m
```

`rows | revenue` measures a group, `this.orders | revenue` one customer's orders, and `orders | revenue` all of them. A
metric reads one table and gives one value. Its rows have to be whole rows of that table, so filter them first, but
don't `flatten` or `select`.

## Rules

A schema can hide rows, as in `orders visible where region == user.region`. Every query already follows such a rule, so
don't repeat it. Totals then count only what can be seen. `user`, or whichever name follows `asking` in the schema, holds
what is known about who is asking, and a query can read it: `orders | where region == user.region`.

## Where a number comes from

`rustle why QUERY.rustle sales month=2026-01-01` shows the rows behind one number of the result, and what each gave it.
For an assistant it is the tool `why`. It needs a result whose rows can be told apart, so keep a key such as `id` in the
last `select`.

## Missing values

There is no NULL. A value that may be missing has a type ending in `?`, and is `none` or `some(x)`.

| To do | Write |
| --- | --- |
| Give a default | `city ?? "unknown"` |
| Ask if it is there | `city is some`, `city is none` |
| Read a field through it | `customer?.name`, which may be missing too |
| Compare it | `city == some("Oslo")`, or `(city ?? "") == "Oslo"` |
| Order by comparing it | give a default first: `(score ?? 0) > 10` |
| Handle both cases | `match city { some(c) => upper(c), none => "?" }` |

Dividing gives an option, because the divisor may be 0: `(a / b) ?? 0`.

## Values

| Kind | How it looks |
| --- | --- |
| Text | `"Oslo"`, double quotes only; `+` joins |
| Date, Instant | `@2026-01-31`, `@2026-01-31T09:30:00Z`; `placed + 30.days`; `month(d)` and `year(d)` give its first day, `date(t)` the day of an Instant, all in UTC |
| Enum case | `Paid`, a plain word, not text |
| Conditions | `==`, `!=`, `<`, `&&`, `\|\|` and `!(…)`; there is no `and`, `or`, `not`, `=` |
| Choice | `if qty > 5 then "bulk" else "single"`; `match status { Paid, Shipped => 1, Placed, Cancelled => 0 }` names all cases |
| Functions | `divide(a, b, digits)`, `lower`, `upper`, `trim`, `contains(text, part)`, `starts_with`, `ends_with`, `like(text, "a%b_")`, `length(text)`, `substring(text, from, count)` counting from 1 |
| From a text | `int(t)`, `decimal(t, digits)`, `date(t)`, `instant(t)`: an option, `none` if it isn't written like one |
| To a text | `text(n)` of an Int or a Date |

`in` looks for a record in a set of records: `{ c: city } in (db.customers | select { c: city })`. Following a `many`
field is usually simpler. There is no list of values to use with `in`; write `(status == Paid || status == Shipped)`.

## Named types

`type Money = Decimal` in a schema gives a kind of value its own name. Fields can then have that type, and the checker
keeps it apart from other numbers. It can be made of `Int`, `Decimal`, `Text`, `Date` or `Instant`, and the data stays
as it is.

```
type Money  = Decimal
type Weight = Decimal
table parcels { key id: Id  weight: Weight  postage: Money }

parcels | where weight > 5 | select { id, postage: postage * 2, each: Money(1.50) + postage }
```

| What | Result |
| --- | --- |
| `weight > 5`, `postage + 1.50` | a number that is written out takes the type beside it |
| `postage + postage`, `postage * 2`, `sum(postage)`, `avg(postage)` | `Money` |
| `postage / postage` | a plain number: how many times it fits |
| `postage + weight`, `postage < weight`, `postage * weight` | an error |
| `Money(x)`, `Decimal(postage)` | give a plain value the type, and take it off again |

Name what shouldn't be mixed up, and leave counts such as `qty` plain, so that `price * qty` stays `Money`.

## JSON

A field of type `Json` can hold anything. Follow names into it with `.`, then say which type to read. The result is an
option, `none` where the value is missing or doesn't fit.

```
events | where (data.age.int() ?? 0) > 40 | select { id, city: data.address.city.text() }
events | flatten data.lines.items() as l | select { id, l.at, qty: l.value.qty.int() }
events | select { id, total: data.lines.items() | sum(value.price.decimal(2) ?? 0) }
```

| To do | Write |
| --- | --- |
| Read a type | `.text()`, `.int()`, `.decimal(2)`, `.bool()`, `.date()`, `.instant()` |
| Ask what is there | `.kind()`: `"object"`, `"list"`, `"text"`, `"number"`, `"bool"` or `"none"` |
| Go to an odd name, or a place in a list | `data.get("first name")`, `data.at(0)` |
| Turn a list into rows | `.items()` gives `{ at, value }`, counting from 0 |
| Turn an object into rows | `.entries()` gives `{ name, value }` |

`Json` itself can't be compared, grouped or sorted; read a type first. A `Json?` field needs `?.` at each step.

## Search by meaning

A field of type `Vector` holds numbers from an embedding model. `near(a, b)` is how far apart two of them are: 0 for the
same meaning, 1 for unrelated ones, at most 2. So the closest rows come first when sorted by it.

```
param question: Vector
docs
| where kind == "help" || kind == "shop"
| sort near(embedding, question)
| take 10
| select { id, title }
```

Give the parameter a list of numbers from the same model, or plain text if Rustle was started with `--embed`. To favour
exact words as well, sort by `near(embedding, question) - mentions(title, "return policy") * 0.1`; `mentions(text, words)`
counts how many of the words stand in the text. If the field is a `Vector?`, begin with `flatten embedding as e` and use
`e`, which leaves out rows without one. Vectors can't be compared or grouped.

## Answers from a model

`ask moods "How does the writer feel?" = reviews | select { review: id, text }` in a schema means that the rows of
`moods` are an AI model's answers, one for each review. Query `moods` like any other table. Only `rustle ask` asks the
model; a query can't. A row may have no answer yet; `reviews | where !({ review: id } in (moods | select { review }))`
finds those.

## Parameters and names

A parameter has a type and is used by its plain name. An id is only comparable with an id of the same table, so to look
one up, take the table as the type and pass the key as the value.

```rustle with buyer=1
param buyer: customers
param since: Date = @2020-01-01
orders | where customer == some(buyer) && placed >= since
```

`let` names a query and `fn` a calculation. They go before the query. A mistake in one is reported even if the query
doesn't use it; a function is then checked with just what its parameters ask for.

```rustle
fn total(o: orders) = o.items | sum(qty * price)
let paid = orders | where status == Paid
paid | group month(placed) as m | select { m, sales: rows | sum(total(this)) } | sort m
```

## Tests

A test after the query gives some rows and the answer. `rustle test FILE --schema SCHEMA` runs it.

```rustle
param since: Date = @2020-01-01
orders | where placed >= since | group status | select { status, n: rows | count }

given since = @2026-01-01
test "old orders are left out" {
  given orders = [
    { id: 1, placed: @2026-01-03, status: Paid },
    { id: 2, placed: @2025-12-31, status: Paid },
  ]
  expect [{ status: Paid, n: 1 }]
}
```

Values are written out, not worked out. Fields the query doesn't use can be left out.

## Indentation instead of braces

`select`, `match` and `where` can be followed by an indented block. If a stage or field after a nested block could
belong to it, close the block with `end` and its name.

```rustle
customers
| select
  id
  latest: this.orders
    | sort placed desc
    | first
  paid: this.orders
    | where status == Paid
    | select
      id
      placed
  end paid
  city
```

Braces are the safer choice when the text is generated.

## When a query is refused

The error has a line, a column and often a `fix` or a `corrected` query. A correction checks against the schema, but
read it before you use it: a misspelled name was matched to the closest one that fits.

An error of the kind `limit` means that the query was fine but used too much time or data. Put `where` before `group` and
nested queries, and select only the fields you need.
