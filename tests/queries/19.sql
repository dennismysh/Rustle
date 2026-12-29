select c.id,(select placed from orders where customer=c.id order by placed desc limit 1) from customers c
