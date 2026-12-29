select o.id,i.line,p.name,i.qty from orders o left join order_items i on i."order"=o.id left join products p on p.sku=i.product
