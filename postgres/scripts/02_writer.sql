-- The Flink record supplies the fact and all its dimension rows.
CREATE PROCEDURE mart.write_sale(sale jsonb)
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO mart.dim_date
    SELECT * FROM jsonb_populate_record(NULL::mart.dim_date, sale->'date')
    ON CONFLICT (sale_date) DO NOTHING;

    INSERT INTO mart.dim_customer
    SELECT * FROM jsonb_populate_record(NULL::mart.dim_customer, sale->'customer')
    ON CONFLICT (source_file, customer_id) DO NOTHING;

    INSERT INTO mart.dim_seller
    SELECT * FROM jsonb_populate_record(NULL::mart.dim_seller, sale->'seller')
    ON CONFLICT (source_file, seller_id) DO NOTHING;

    INSERT INTO mart.dim_product
    SELECT * FROM jsonb_populate_record(NULL::mart.dim_product, sale->'product')
    ON CONFLICT (source_file, product_id) DO NOTHING;

    INSERT INTO mart.dim_store
    SELECT * FROM jsonb_populate_record(NULL::mart.dim_store, sale->'store')
    ON CONFLICT (email) DO NOTHING;

    INSERT INTO mart.dim_supplier
    SELECT * FROM jsonb_populate_record(NULL::mart.dim_supplier, sale->'supplier')
    ON CONFLICT (email) DO NOTHING;

    INSERT INTO mart.fact_sale
    SELECT * FROM jsonb_populate_record(NULL::mart.fact_sale, sale->'sale')
    ON CONFLICT (source_file, source_id) DO NOTHING;
END;
$$;
