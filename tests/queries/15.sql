select category,sum(qty*price) from order_items i join products p on p.sku=product join orders o on o.id=i."order" where status<>'Cancelled' group by 1
