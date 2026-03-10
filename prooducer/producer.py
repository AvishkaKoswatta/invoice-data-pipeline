# import psycopg2
# import random
# from faker import Faker
# from datetime import datetime, timedelta
# import os
# from dotenv import load_dotenv

# load_dotenv()

# fake = Faker()

# # ------------------------------
# # Postgres Connection
# # ------------------------------

# conn = psycopg2.connect(
#     host=os.getenv("POSTGRES_HOST"),
#     port=os.getenv("POSTGRES_PORT"),
#     database=os.getenv("POSTGRES_DB"),
#     user=os.getenv("POSTGRES_USER"),
#     password=os.getenv("POSTGRES_PASSWORD"),
# )
# cursor = conn.cursor()

# # ------------------------------
# # Clean Tables
# # ------------------------------

# cursor.execute("""
# TRUNCATE payments, line_items, invoices, customers
# RESTART IDENTITY CASCADE
# """)

# conn.commit()

# print("Tables cleared")
# # ------------------------------
# # Generate Customers
# # ------------------------------
# customers = []

# for i in range(100):
#     firstname = fake.first_name()
#     lastname = fake.last_name()
#     phone = fake.numerify("07########")
#     city = fake.city()
#     email = fake.unique.email()

#     cursor.execute("""
#         INSERT INTO customers
#         (firstname, lastname, phone, city, email, created_at, updated_at)
#         VALUES (%s,%s,%s,%s,%s,NOW(),NOW())
#         RETURNING customer_id
#     """, (firstname, lastname, phone, city, email))

#     customer_id = cursor.fetchone()[0]
#     customers.append(customer_id)

# conn.commit()

# print("Inserted 100 customers")

# # ------------------------------
# # Generate Invoices
# # ------------------------------
# invoice_ids = []

# for i in range(500):

#     customer_id = random.choice(customers)

#     invoice_date = fake.date_between(start_date='-1y', end_date='today')
#     due_date = invoice_date + timedelta(days=random.choice([15,30,45]))

#     status = random.choice(["pending","paid","overdue"])

#     cursor.execute("""
#         INSERT INTO invoices
#         (customer_id, invoice_number, invoice_date, due_date, total_amount, status, created_at, updated_at)
#         VALUES (%s,%s,%s,%s,%s,%s,NOW(),NOW())
#         RETURNING invoice_id
#     """, (
#         customer_id,
#         f"INV-{1000+i}",
#         invoice_date,
#         due_date,
#         0,
#         status
#     ))

#     invoice_id = cursor.fetchone()[0]
#     invoice_ids.append((invoice_id,status,invoice_date,due_date))

# conn.commit()

# print("Inserted 500 invoices")

# # ------------------------------
# # Generate Line Items
# # ------------------------------
# for invoice_id, status, invoice_date, due_date in invoice_ids:

#     num_items = random.randint(1,5)

#     total_amount = 0

#     for i in range(num_items):

#         quantity = random.randint(1,10)
#         unit_price = round(random.uniform(10,500),2)
#         line_total = round(quantity * unit_price,2)

#         total_amount += line_total
#         cursor.execute("""
#             INSERT INTO line_items
#             (invoice_id, product_name, quantity, unit_price, created_at)
#             VALUES (%s,%s,%s,%s,NOW())
#         """, (
#             invoice_id,
#             fake.word().capitalize(),
#             quantity,
#             unit_price
#         ))

#     # update invoice total
#     cursor.execute("""
#         UPDATE invoices
#         SET total_amount = %s
#         WHERE invoice_id = %s
#     """, (round(total_amount,2), invoice_id))

# conn.commit()

# print("Inserted line items")

# # ------------------------------
# # Generate Payments
# # ------------------------------
# for invoice_id, status, invoice_date, due_date in invoice_ids:

#     if status == "paid":

#         cursor.execute("""
#             SELECT total_amount FROM invoices
#             WHERE invoice_id = %s
#         """, (invoice_id,))

#         total_amount = cursor.fetchone()[0]

#         payment_date = fake.date_between(
#             start_date=invoice_date,
#             end_date=due_date
#         )

#         cursor.execute("""
#             INSERT INTO payments
#             (invoice_id, amount_paid, payment_date, method, created_at, updated_at)
#             VALUES (%s,%s,%s,%s,NOW(),NOW())
#         """, (
#             invoice_id,
#             total_amount,
#             payment_date,
#             random.choice(["cash","credit_card","bank_transfer"])
#         ))

# conn.commit()

# print("Inserted payments")

# cursor.close()
# conn.close()

# print("Data generation complete")






import psycopg2
import random
from faker import Faker
from datetime import datetime, timedelta
import os
from dotenv import load_dotenv

load_dotenv()
fake = Faker()


products = [
    {"name": "Football", "price": 45},
    {"name": "Basketball", "price": 55},
    {"name": "Cricket Bat", "price": 120},
    {"name": "Tennis Racket", "price": 150},
    {"name": "Badminton Shuttle", "price": 15},
    {"name": "Running Shoes", "price": 220},
    {"name": "Sports Bag", "price": 80},
    {"name": "Water Bottle", "price": 20}
]



conn = psycopg2.connect(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    database=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)

cursor = conn.cursor()



cursor.execute("""
TRUNCATE payments, line_items, invoices, customers
RESTART IDENTITY CASCADE
""")

conn.commit()

print("Tables cleared")



store_open = datetime.now().replace(hour=9, minute=0, second=0)
store_close = datetime.now().replace(hour=20, minute=0, second=0)

customers = []



num_customers = random.randint(40, 80)

for i in range(num_customers):

    firstname = fake.first_name()
    lastname = fake.last_name()

    cursor.execute("""
        INSERT INTO customers
        (firstname, lastname, phone, city, email, created_at, updated_at)
        VALUES (%s,%s,%s,%s,%s,NOW(),NOW())
        RETURNING customer_id
    """, (
        firstname,
        lastname,
        fake.numerify("07########"),
        fake.city(),
        fake.unique.email()
    ))

    customer_id = cursor.fetchone()[0]
    customers.append(customer_id)

conn.commit()

print(f"{num_customers} customers visited store")

 

invoice_ids = []

for customer_id in customers:

    # Only some customers buy something
    if random.random() < 0.55:
        
        invoice_time = fake.date_time_between(
            start_date=store_open,
            end_date=store_close
        )

        due_date = invoice_time + timedelta(days=30)

        status = random.choices(
            ["paid", "pending", "overdue"],
            weights=[70,20,10]
        )[0]

        cursor.execute("""
            INSERT INTO invoices
            (customer_id, invoice_number, invoice_date, due_date, total_amount, status, created_at, updated_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            RETURNING invoice_id
        """, (
            customer_id,
            f"INV-{random.randint(10000,99999)}",
            invoice_time,
            due_date,
            0,
            status,
            invoice_time,
            invoice_time
        ))

        invoice_id = cursor.fetchone()[0]

        invoice_ids.append((invoice_id, status, invoice_time))

conn.commit()

print(f"{len(invoice_ids)} invoices created")

 

for invoice_id, status, invoice_time in invoice_ids:

    num_items = random.randint(1,4)
    total = 0

    for i in range(num_items):

        product = random.choice(products)

        quantity = random.randint(1,3)

        line_total = quantity * product["price"]
        total += line_total

        cursor.execute("""
            INSERT INTO line_items
            (invoice_id, product_name, quantity, unit_price, created_at)
            VALUES (%s,%s,%s,%s,%s)
        """, (
            invoice_id,
            product["name"],
            quantity,
            product["price"],
            invoice_time
        ))

    cursor.execute("""
        UPDATE invoices
        SET total_amount = %s
        WHERE invoice_id = %s
    """, (total, invoice_id))

conn.commit()

print("Line items generated")

 

for invoice_id, status, invoice_time in invoice_ids:

    if status == "paid":

        cursor.execute("""
            SELECT total_amount FROM invoices
            WHERE invoice_id = %s
        """, (invoice_id,))

        total = cursor.fetchone()[0]

        payment_time = invoice_time + timedelta(minutes=random.randint(1,60))

        cursor.execute("""
            INSERT INTO payments
            (invoice_id, amount_paid, payment_date, method, created_at, updated_at)
            VALUES (%s,%s,%s,%s,%s,%s)
        """, (
            invoice_id,
            total,
            payment_time,
            random.choice(["cash","credit_card","bank_transfer"]),
            payment_time,
            payment_time
        ))

conn.commit()

print("Payments generated")

cursor.close()
conn.close()

print("Realistic one-day store data generated")