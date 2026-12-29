select id from orders o where (select coalesce(sum(amount),0) from payments where "order"=o.id)<(select coalesce(sum(qty*price),0) from order_items i where i."order"=o.id)
