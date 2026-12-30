// Each example is a query, and the folder with its data and schema.
export const FILES = {
  shop: ['customers', 'products', 'orders', 'order_items', 'payments'],
  people: ['employees'],
}

export const EXAMPLES = [
  {
    id: 'orders',
    name: 'Orders with their lines',
    data: 'shop',
    query: `// Each order with its lines inside it.
// There are no joins: a dot follows a reference.
orders
| where status != Cancelled
| select {
    id,
    who:   customer?.name ?? "Guest",
    placed,
    total: total(this),
    items: items | select { line, product: product.name, qty, price } | sort line
  }
| sort total desc, id
| take 8
`,
  },
  {
    id: 'months',
    name: 'Sales by month, gaps filled',
    data: 'shop',
    query: `// What each category sold in every month, months without sales included.
(products | select { category } | distinct) as p
| select {
    category,
    months: every 1.month from @2025-11-01 to @2026-01-31 as m
      | select {
          month: m.start,
          sales: order_items
            | where product.category == p.category && order.placed >= m.start && order.placed < m.next
            | sum(qty * price)
        }
      | sort month
  }
| sort category
`,
  },
  {
    id: 'mistake',
    name: 'A mistake, caught early',
    data: 'shop',
    query: `// This has a mistake: a guest order has no customer.
// Rustle says so before it reads any data.
orders
| select { id, city: customer.city }
| sort id
`,
  },
  {
    id: 'parameters',
    name: 'A query with parameters',
    data: 'shop',
    query: `// A parameter is typed too. Set it below and run again.
param since: Date = @2026-01-01
param town: Text?

customers
| where town == none || city == town
| select { name, recent: this.orders | where placed >= since | count }
| sort recent desc, name
`,
  },
  {
    id: 'tests',
    name: 'Tests beside a query',
    data: 'shop',
    query: `// The tests stand beside the query and run on their own rows.
orders
| group status
| select { status, n: rows | count }
| sort n desc, status

test "each order counts once" {
  given orders = [{ id: 1, status: Paid }, { id: 2, status: Paid }, { id: 3, status: Placed }]
  expect [{ status: Paid, n: 2 }, { status: Placed, n: 1 }]
}
test "no orders yet" { given orders = []  expect [] }
`,
  },
  {
    id: 'tree',
    name: 'Everyone under a manager',
    data: 'people',
    query: `// Everyone under each manager, however deep.
employees as top
| where manager == none
| select {
    name,
    team: employees | where id == top.id | expand reports as depth to 5 | select { depth, name, role } | sort depth, name
  }
`,
  },
]
