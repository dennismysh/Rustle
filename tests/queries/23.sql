select date(placed,'start of month'),sum(status='Paid'),sum(status='Shipped'),sum(status='Cancelled') from orders group by 1
