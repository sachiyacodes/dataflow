SELECT DISTINCT ON (product_id)
    product_id,
    product_category
FROM raw.raw_order_items
ORDER BY product_id, product_category
