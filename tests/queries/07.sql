select id from customers c where not exists(select 1 from orders where customer=c.id)
