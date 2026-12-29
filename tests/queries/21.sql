select placed,s,sum(s) over(order by placed) from (select placed,sum((select coalesce(sum(qty*price),0) from order_items i where i."order"=o.id)) s from orders o group by 1) order by 1
