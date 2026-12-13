SELECT DISTINCT ON (customer_id)
    customer_id,
    customer_state
FROM raw.raw_orders
ORDER BY customer_id, order_purchase_timestamp DESC
