select id from orders o where exists(select 1 from order_items i join products p on p.sku=i.product where i."order"=o.id and p.category='Coffee')
