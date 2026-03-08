import psycopg2
import random
from faker import Faker
from datetime import datetime, timedelta
import os
from dotenv import load_dotenv

load_dotenv()

fake = Faker()

# ------------------------------
# Postgres Connection
# ------------------------------

conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    database=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)
cursor = conn.cursor()

# ------------------------------
# Clean Tables
# ------------------------------

cursor.execute("""
TRUNCATE payments, line_items, invoices, customers
RESTART IDENTITY CASCADE
""")

conn.commit()

print("Tables cleared")
# ------------------------------
# Generate Customers
# ------------------------------
customers = []

for i in range(100):
    firstname = fake.first_name()
    lastname = fake.last_name()
    phone = fake.numerify("07########")
    city = fake.city()
    email = fake.unique.email()

    cursor.execute("""
        INSERT INTO customers
        (firstname, lastname, phone, city, email, created_at, updated_at)
        VALUES (%s,%s,%s,%s,%s,NOW(),NOW())
        RETURNING customer_id
    """, (firstname, lastname, phone, city, email))

    customer_id = cursor.fetchone()[0]
    customers.append(customer_id)

conn.commit()

print("Inserted 100 customers")

# ------------------------------
# Generate Invoices
# ------------------------------
invoice_ids = []

for i in range(500):

    customer_id = random.choice(customers)

    invoice_date = fake.date_between(start_date='-1y', end_date='today')
    due_date = invoice_date + timedelta(days=random.choice([15,30,45]))

    status = random.choice(["pending","paid","overdue"])

    cursor.execute("""
        INSERT INTO invoices
        (customer_id, invoice_number, invoice_date, due_date, total_amount, status, created_at, updated_at)
        VALUES (%s,%s,%s,%s,%s,%s,NOW(),NOW())
        RETURNING invoice_id
    """, (
        customer_id,
        f"INV-{1000+i}",
        invoice_date,
        due_date,
        0,
        status
    ))

    invoice_id = cursor.fetchone()[0]
    invoice_ids.append((invoice_id,status,invoice_date,due_date))

conn.commit()

print("Inserted 500 invoices")

# ------------------------------
# Generate Line Items
# ------------------------------
for invoice_id, status, invoice_date, due_date in invoice_ids:

    num_items = random.randint(1,5)

    total_amount = 0

    for i in range(num_items):

        quantity = random.randint(1,10)
        unit_price = round(random.uniform(10,500),2)
        line_total = round(quantity * unit_price,2)

        total_amount += line_total
        cursor.execute("""
            INSERT INTO line_items
            (invoice_id, product_name, quantity, unit_price, created_at)
            VALUES (%s,%s,%s,%s,NOW())
        """, (
            invoice_id,
            fake.word().capitalize(),
            quantity,
            unit_price
        ))

    # update invoice total
    cursor.execute("""
        UPDATE invoices
        SET total_amount = %s
        WHERE invoice_id = %s
    """, (round(total_amount,2), invoice_id))

conn.commit()

print("Inserted line items")

# ------------------------------
# Generate Payments
# ------------------------------
for invoice_id, status, invoice_date, due_date in invoice_ids:

    if status == "paid":

        cursor.execute("""
            SELECT total_amount FROM invoices
            WHERE invoice_id = %s
        """, (invoice_id,))

        total_amount = cursor.fetchone()[0]

        payment_date = fake.date_between(
            start_date=invoice_date,
            end_date=due_date
        )

        cursor.execute("""
            INSERT INTO payments
            (invoice_id, amount_paid, payment_date, method, created_at, updated_at)
            VALUES (%s,%s,%s,%s,NOW(),NOW())
        """, (
            invoice_id,
            total_amount,
            payment_date,
            random.choice(["cash","credit_card","bank_transfer"])
        ))

conn.commit()

print("Inserted payments")

cursor.close()
conn.close()

print("Data generation complete")