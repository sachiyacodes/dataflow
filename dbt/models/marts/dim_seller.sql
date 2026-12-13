SELECT DISTINCT ON (seller_id)
    seller_id,
    seller_state
FROM raw.raw_order_items
ORDER BY seller_id, seller_state
