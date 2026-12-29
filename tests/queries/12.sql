select o.id,(select coalesce(sum(qty*price),0) from order_items i where i."order"=o.id) from orders o
