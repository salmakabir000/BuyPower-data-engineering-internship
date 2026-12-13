-- @description: Sales per product, joining four tables.
SELECT p.name AS product, r.name AS region, sum(i.quantity * i.unit_price) AS revenue
FROM sales.order_items AS i
JOIN sales.orders AS o ON o.id = i.order_id
JOIN sales.products AS p ON p.id = i.product_id
JOIN sales.customers AS c ON c.id = o.customer_id
JOIN sales.regions AS r ON r.id = c.region_id
GROUP BY p.name, r.name
