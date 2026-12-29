select c.id,c.name,coalesce(sum(qty*price),0) from customers c left join orders o on o.customer=c.id left join order_items i on i."order"=o.id group by c.id
