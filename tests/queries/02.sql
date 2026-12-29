select o.id,coalesce(c.name,'Guest') from orders o left join customers c on c.id=o.customer
