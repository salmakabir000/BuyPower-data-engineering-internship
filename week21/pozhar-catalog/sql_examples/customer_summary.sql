-- @description: One row per customer with their order totals. Shows a CTE, a join, and a calculation.
-- @column customer_id: The customer's id
-- @column customer_name: The customer's name
-- @column order_count: How many orders they placed
-- @column total_spent: Everything they spent
WITH order_totals AS (
    SELECT customer_id, count(*) AS order_count, sum(amount) AS total_spent
    FROM sales.orders
    GROUP BY customer_id
)
SELECT
    c.id AS customer_id,
    c.name AS customer_name,
    COALESCE(t.order_count, 0) AS order_count,
    COALESCE(t.total_spent, 0) AS total_spent
FROM sales.customers AS c
LEFT JOIN order_totals AS t ON t.customer_id = c.id
