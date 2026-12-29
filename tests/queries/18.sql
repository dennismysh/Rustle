select o.id,(select coalesce(sum(qty*price),0) from order_items i where i."order"=o.id) t from orders o order by t desc,o.id limit 10
