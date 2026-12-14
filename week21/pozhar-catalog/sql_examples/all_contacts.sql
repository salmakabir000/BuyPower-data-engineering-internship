-- @description: Customers and suppliers in one list (a UNION).
SELECT name, email FROM sales.customers
UNION ALL
SELECT name, email FROM sales.suppliers
