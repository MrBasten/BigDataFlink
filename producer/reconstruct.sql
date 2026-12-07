SELECT row_to_json(sale) FROM (
    SELECT f.source_file, f.source_id AS id, f.sale_date,
           f.customer_id AS sale_customer_id, f.seller_id AS sale_seller_id,
           f.product_id AS sale_product_id, f.quantity AS sale_quantity,
           f.total_price AS sale_total_price,
           c.first_name AS customer_first_name, c.last_name AS customer_last_name,
           c.age AS customer_age, c.email AS customer_email, c.country AS customer_country,
           c.postal_code AS customer_postal_code, c.pet_type AS customer_pet_type,
           c.pet_name AS customer_pet_name, c.pet_breed AS customer_pet_breed,
           s.first_name AS seller_first_name, s.last_name AS seller_last_name,
           s.email AS seller_email, s.country AS seller_country, s.postal_code AS seller_postal_code,
           p.name AS product_name, p.category AS product_category, p.price AS product_price,
           p.stock_quantity AS product_quantity, p.pet_category, p.weight AS product_weight,
           p.color AS product_color, p.size AS product_size, p.brand AS product_brand,
           p.material AS product_material, p.description AS product_description,
           p.rating AS product_rating, p.review_count AS product_reviews,
           p.release_date AS product_release_date, p.expiry_date AS product_expiry_date,
           t.name AS store_name, t.location AS store_location, t.city AS store_city,
           t.state_code AS store_state, t.country AS store_country, t.phone AS store_phone,
           t.email AS store_email, v.name AS supplier_name, v.contact_name AS supplier_contact,
           v.email AS supplier_email, v.phone AS supplier_phone, v.address AS supplier_address,
           v.city AS supplier_city, v.country AS supplier_country
    FROM mart.fact_sale f
    JOIN mart.dim_customer c USING (source_file, customer_id)
    JOIN mart.dim_seller s USING (source_file, seller_id)
    JOIN mart.dim_product p USING (source_file, product_id)
    JOIN mart.dim_date d USING (sale_date)
    JOIN mart.dim_store t ON t.email = f.store_email
    JOIN mart.dim_supplier v ON v.email = f.supplier_email
    WHERE f.source_file = %s
) AS sale
