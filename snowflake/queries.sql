DROP DATABASE invoice_sf_db;

CREATE DATABASE invoice_sf_db;
CREATE SCHEMA invoice_sf_db.RAW;

CREATE SCHEMA IF NOT EXISTS INVOICE_SF_DB.BRONZE;
CREATE SCHEMA IF NOT EXISTS INVOICE_SF_DB.SILVER;
CREATE SCHEMA IF NOT EXISTS INVOICE_SF_DB.GOLD;

-- ------------------------------
-- 1. Customers Table
-- ------------------------------
CREATE OR REPLACE TABLE RAW.customers (
    customer_id    INT AUTOINCREMENT PRIMARY KEY,
    firstname      STRING NOT NULL,
    lastname       STRING NOT NULL,
    phone          STRING,
    city           STRING,
    email          STRING UNIQUE NOT NULL,
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
);

-- ------------------------------
-- 2. Invoices Table
-- ------------------------------
CREATE OR REPLACE TABLE RAW.invoices (
    invoice_id     INT AUTOINCREMENT PRIMARY KEY,
    customer_id    INT NOT NULL,
    invoice_number STRING UNIQUE NOT NULL,
    invoice_date   DATE NOT NULL,
    due_date       DATE NOT NULL,
    total_amount   NUMBER(10,2) DEFAULT 0,
    status         STRING,
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_invoices_customer FOREIGN KEY (customer_id)
        REFERENCES customers(customer_id)
);

-- ------------------------------
-- 3. Line Items Table
-- ------------------------------
CREATE OR REPLACE TABLE RAW.line_items (
    line_item_id   INT AUTOINCREMENT PRIMARY KEY,
    invoice_id     INT NOT NULL,
    product_name   STRING NOT NULL,
    quantity       INT NOT NULL,
    unit_price     NUMBER(10,2) NOT NULL,
    line_total     NUMBER(10,2) NOT NULL,
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_line_items_invoice FOREIGN KEY (invoice_id)
        REFERENCES invoices(invoice_id)
);

-- ------------------------------
-- 4. Payments Table
-- ------------------------------
CREATE OR REPLACE TABLE RAW.payments (
    payment_id     INT AUTOINCREMENT PRIMARY KEY,
    invoice_id     INT NOT NULL,
    amount_paid    NUMBER(10,2) NOT NULL,
    payment_date   DATE NOT NULL,
    method         STRING,
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_payments_invoice FOREIGN KEY (invoice_id)
        REFERENCES invoices(invoice_id)
);

-- secure connection between Snowflake and S3
CREATE OR REPLACE STORAGE INTEGRATION invoice_int
TYPE = EXTERNAL_STAGE
STORAGE_PROVIDER = 'S3'
ENABLED = TRUE
STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::490909520939:role/invoice-sf-role'
STORAGE_ALLOWED_LOCATIONS = ('s3://daily-invoice-pipeline/raw/');

-- For describe 
DESC INTEGRATION invoice_int;

CREATE OR REPLACE FILE FORMAT invoice_format
TYPE = 'CSV'
FIELD_DELIMITER = ','
RECORD_DELIMITER = '\n'
SKIP_HEADER = 1;

CREATE OR REPLACE STAGE invoice_stage
STORAGE_INTEGRATION = invoice_int
URL = 's3://daily-invoice-pipeline/raw/'
FILE_FORMAT = invoice_format;

list @invoice_stage;

COPY INTO invoice_sf_db.RAW.customers
FROM @invoice_stage
FILE_FORMAT = (FORMAT_NAME = invoice_format)
PATTERN = '.*customers.*\.csv$';

COPY INTO invoice_sf_db.RAW.invoices
FROM @invoice_stage
FILE_FORMAT = (FORMAT_NAME = invoice_format)
PATTERN = '.*invoices.*\.csv$';

COPY INTO invoice_sf_db.RAW.line_items
FROM @invoice_stage
FILE_FORMAT = (FORMAT_NAME = invoice_format)
PATTERN = '.*line_items.*\.csv$';

COPY INTO invoice_sf_db.RAW.payments
FROM @invoice_stage
FILE_FORMAT = (FORMAT_NAME = invoice_format)
PATTERN = '.*payments.*\.csv$';

CREATE OR REPLACE TABLE RAW.customers_stg LIKE RAW.customers;
CREATE OR REPLACE TABLE RAW.invoices_stg LIKE RAW.invoices;
CREATE OR REPLACE TABLE RAW.line_items_stg LIKE RAW.line_items;
CREATE OR REPLACE TABLE RAW.payments_stg LIKE RAW.payments;