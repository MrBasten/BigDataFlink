CREATE SCHEMA mart;

CREATE TABLE mart.dim_date (
    sale_date date PRIMARY KEY,
    sale_year integer NOT NULL,
    sale_month integer NOT NULL,
    sale_quarter integer NOT NULL
);

CREATE TABLE mart.dim_customer (
    source_file smallint NOT NULL,
    customer_id integer NOT NULL,
    first_name text NOT NULL,
    last_name text NOT NULL,
    age smallint NOT NULL,
    email text NOT NULL,
    country text NOT NULL,
    postal_code text,
    pet_type text NOT NULL,
    pet_name text NOT NULL,
    pet_breed text NOT NULL,
    PRIMARY KEY (source_file, customer_id)
);

CREATE TABLE mart.dim_seller (
    source_file smallint NOT NULL,
    seller_id integer NOT NULL,
    first_name text NOT NULL,
    last_name text NOT NULL,
    email text NOT NULL,
    country text NOT NULL,
    postal_code text,
    PRIMARY KEY (source_file, seller_id)
);

CREATE TABLE mart.dim_product (
    source_file smallint NOT NULL,
    product_id integer NOT NULL,
    name text NOT NULL,
    category text NOT NULL,
    price numeric(12, 2) NOT NULL,
    stock_quantity integer NOT NULL,
    pet_category text NOT NULL,
    weight numeric(8, 1) NOT NULL,
    color text NOT NULL,
    size text NOT NULL,
    brand text NOT NULL,
    material text NOT NULL,
    description text NOT NULL,
    rating numeric(2, 1) NOT NULL,
    review_count integer NOT NULL,
    release_date date NOT NULL,
    expiry_date date NOT NULL,
    PRIMARY KEY (source_file, product_id)
);

CREATE TABLE mart.dim_store (
    email text PRIMARY KEY,
    name text NOT NULL,
    location text NOT NULL,
    city text NOT NULL,
    state_code text,
    country text NOT NULL,
    phone text NOT NULL
);

CREATE TABLE mart.dim_supplier (
    email text PRIMARY KEY,
    name text NOT NULL,
    contact_name text NOT NULL,
    phone text NOT NULL,
    address text NOT NULL,
    city text NOT NULL,
    country text NOT NULL
);

CREATE TABLE mart.fact_sale (
    source_file smallint NOT NULL,
    source_id integer NOT NULL,
    sale_date date NOT NULL REFERENCES mart.dim_date,
    customer_id integer NOT NULL,
    seller_id integer NOT NULL,
    product_id integer NOT NULL,
    store_email text NOT NULL REFERENCES mart.dim_store,
    supplier_email text NOT NULL REFERENCES mart.dim_supplier,
    quantity integer NOT NULL CHECK (quantity > 0),
    total_price numeric(12, 2) NOT NULL CHECK (total_price >= 0),
    PRIMARY KEY (source_file, source_id),
    FOREIGN KEY (source_file, customer_id) REFERENCES mart.dim_customer,
    FOREIGN KEY (source_file, seller_id) REFERENCES mart.dim_seller,
    FOREIGN KEY (source_file, product_id) REFERENCES mart.dim_product
);
