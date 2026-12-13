-- Star-schema fact model for Olist order items with FX conversion and delivery SLA flags
SELECT
    i.order_id || '-' || i.order_item_id AS order_item_key,
    i.order_id,
    i.order_item_id,
    o.customer_id,
    o.customer_state,
    i.seller_id,
    i.seller_state,
    i.product_id,
    i.product_category,
    CAST(o.order_purchase_timestamp AS DATE) AS order_date,
    o.order_status,
    o.payment_type,
    o.review_score,
    i.price_brl,
    i.freight_brl,
    ROUND(i.price_brl / COALESCE(fx.brl_per_usd, 5.0), 2) AS price_usd,
    CASE WHEN o.order_delivered_customer_date > o.order_estimated_delivery_date THEN 1 ELSE 0 END AS is_late
FROM raw.raw_order_items i
INNER JOIN raw.raw_orders o ON i.order_id = o.order_id
LEFT JOIN raw.raw_fx_rates fx ON CAST(o.order_purchase_timestamp AS DATE) = fx.rate_date
