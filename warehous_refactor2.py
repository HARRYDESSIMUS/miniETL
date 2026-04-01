import pandas as pd
from pathlib import Path
from sqlalchemy import create_engine, text, MetaData
from sqlalchemy.dialects.postgresql import insert
import psycopg2
import io

# ============================================================
#  CONFIG POSTGRES
# ============================================================
PG_USER = "amazone"
PG_PASSWORD = "Audrey01"
PG_HOST = "localhost"
PG_PORT = "5432"
PG_DB = "warehouse"

engine = create_engine(
    f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
)

# ============================================================
#  EXTRACT
# ============================================================
csv_path = Path(__file__).parent / "data" / "Amazon_transformed.csv"
df = pd.read_csv(csv_path)

# ============================================================
#  TRANSFORM
# ============================================================
df["OrderDate"] = pd.to_datetime(df["OrderDate"])
df["date_id"] = df["OrderDate"].dt.strftime("%Y%m%d").astype(int)

# ----------------- DIM CUSTOMER -----------------
dim_customer = df[["CustomerID", "CustomerName", "City", "State", "Country"]].drop_duplicates()

dim_customer = dim_customer.rename(columns={
    "CustomerID": "customer_id",
    "CustomerName": "customer_name",
    "City": "city",
    "State": "state",
    "Country": "country",
})

# ----------------- DIM PRODUCT -----------------
dim_product = df[["ProductID", "ProductName", "Category", "Brand", "UnitPrice"]].drop_duplicates()

dim_product = dim_product.rename(columns={
    "ProductID": "product_id",
    "ProductName": "product_name",
    "Category": "category",
    "Brand": "brand",
    "UnitPrice": "unit_price",
})

# ----------------- DIM SELLER -----------------
dim_seller = df[["SellerID"]].drop_duplicates()
dim_seller = dim_seller.rename(columns={"SellerID": "seller_id"})

# ----------------- DIM DATE -----------------
dim_date = pd.DataFrame({
    "date_id": df["date_id"],
    "day": df["OrderDate"].dt.day,
    "month": df["OrderDate"].dt.month,
    "year": df["OrderDate"].dt.year,
    "quarter": df["OrderDate"].dt.quarter,
}).drop_duplicates()

# ----------------- FACT SALES -----------------
fact_sales = df.rename(columns={
    "OrderID": "order_id",
    "CustomerID": "customer_id",
    "ProductID": "product_id",
    "SellerID": "seller_id",
    "OrderDate": "date_id",
    "Quantity": "quantity",
    "UnitPrice": "unit_price",
    "Discount": "discount",
    "Tax": "tax",
    "ShippingCost": "shipping_cost",
    "TotalAmount": "total_amount",
    "PaymentMethod": "payment_method",
    "OrderStatus": "order_status",
})

fact_sales = fact_sales[[
    "order_id", "customer_id", "product_id", "seller_id", "date_id",
    "quantity", "unit_price", "discount", "tax", "shipping_cost",
    "total_amount", "payment_method", "order_status"
]]

# ============================================================
#  CREATE TABLES
# ============================================================
def create_tables():
    with engine.begin() as con:
        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_customer (
            customer_id TEXT PRIMARY KEY,
            customer_name TEXT,
            city TEXT,
            state TEXT,
            country TEXT
        );
        """))

        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_product (
            product_id TEXT PRIMARY KEY,
            product_name TEXT,
            category TEXT,
            brand TEXT,
            unit_price DECIMAL(10,2)
        );
        """))

        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_seller (
            seller_id TEXT PRIMARY KEY
        );
        """))

        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_date (
            date_id INT PRIMARY KEY,
            day INT,
            month INT,
            year INT,
            quarter INT
        );
        """))

        con.execute(text("""
        CREATE TABLE IF NOT EXISTS fact_sales (
            sale_id SERIAL PRIMARY KEY,
            order_id TEXT,
            date_id INT REFERENCES dim_date(date_id),
            customer_id TEXT REFERENCES dim_customer(customer_id),
            product_id TEXT REFERENCES dim_product(product_id),
            seller_id TEXT REFERENCES dim_seller(seller_id),
            quantity INT,
            unit_price DECIMAL(10,2),
            discount DECIMAL(10,2),
            tax DECIMAL(10,2),
            shipping_cost DECIMAL(10,2),
            total_amount DECIMAL(10,2),
            payment_method TEXT,
            order_status TEXT
        );
        """))

# ============================================================
#  UPSERT DIMENSIONS
# ============================================================
def upsert_batch(table_name, df, batch_size=1000):
    meta = MetaData()
    meta.reflect(engine)
    table = meta.tables[table_name]

    records = df.to_dict(orient="records")

    with engine.begin() as conn:
        for i in range(0, len(records), batch_size):
            batch = records[i:i+batch_size]
            stmt = insert(table).values(batch)
            stmt = stmt.on_conflict_do_nothing()
            conn.execute(stmt)

# ============================================================
#  COPY FACT FROM DATAFRAME
# ============================================================
def copy_fact_from_df(df):
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)

    with engine.begin() as conn:
        cursor = conn.connection.cursor()
        cursor.copy_expert(
            "COPY fact_sales(order_id, customer_id, product_id, seller_id, date_id, "
            "quantity, unit_price, discount, tax, shipping_cost, total_amount, payment_method, order_status) "
            "FROM STDIN WITH CSV",
            buffer
        )
        cursor.close()

# ============================================================
#  MAIN ETL
# ============================================================
def run_etl():
    print("Création des tables...")
    create_tables()

    print("Chargement des dimensions (UPSERT)...")
    upsert_batch("dim_customer", dim_customer)
    upsert_batch("dim_product", dim_product)
    upsert_batch("dim_seller", dim_seller)
    upsert_batch("dim_date", dim_date)

    print("Chargement de la fact table...")
    copy_fact_from_df(fact_sales)

    print("ETL terminé avec succès.")

# ============================================================
#  RUN
# ============================================================
if __name__ == "__main__":
    run_etl()
