import pandas as pd
from pathlib import Path
from sqlalchemy import create_engine, text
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
#  PATHS
# ============================================================
BASEDIR = Path(__file__).resolve().parent
DATADIR = BASEDIR / "data"
INPUT_FILE = DATADIR / "Amazon.csv"
OUTPUT_FILE = DATADIR / "Amazon_transformed.csv"

# ============================================================
#  1. CRÉATION DU SCHÉMA ET DES TABLES DWH
# ============================================================
DDL = """
CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_id      VARCHAR(50) PRIMARY KEY,
    customer_name    VARCHAR(255),
    city             VARCHAR(255),
    state            VARCHAR(255),
    country          VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_id       VARCHAR(50) PRIMARY KEY,
    product_name     VARCHAR(255),
    category         VARCHAR(255),
    brand            VARCHAR(255),
    unit_price       NUMERIC(10, 2) CHECK (unit_price >= 0)
);

CREATE TABLE IF NOT EXISTS dw.dim_seller (
    seller_id        VARCHAR(50) PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_id          INTEGER PRIMARY KEY,
    day              SMALLINT  CHECK (day BETWEEN 1 AND 31),
    month            SMALLINT  CHECK (month BETWEEN 1 AND 12),
    year             SMALLINT  CHECK (year BETWEEN 2000 AND 2100),
    quarter          SMALLINT  CHECK (quarter BETWEEN 1 AND 4)
);

CREATE TABLE IF NOT EXISTS dw.fact_sales (
    order_id         VARCHAR(50),
    customer_id      VARCHAR(50) REFERENCES dw.dim_customer(customer_id),
    product_id       VARCHAR(50) REFERENCES dw.dim_product(product_id),
    seller_id        VARCHAR(50) REFERENCES dw.dim_seller(seller_id),
    date_id          INTEGER      REFERENCES dw.dim_date(date_id),
    quantity         INTEGER      CHECK (quantity >= 1),
    unit_price       NUMERIC(10, 2),
    discount         NUMERIC(10, 2) DEFAULT 0 CHECK (discount >= 0),
    tax              NUMERIC(10, 2) DEFAULT 0 CHECK (tax >= 0),
    shipping_cost    NUMERIC(10, 2) DEFAULT 0 CHECK (shipping_cost >= 0)
);
"""


def initialize_schema(engine):
    print("=== Création du schéma et des tables DWH ===")
    with engine.connect() as conn:
        conn.execute(text(DDL))
        conn.commit()
    print("Schéma DWH prêt.")


# ============================================================
#  2. EXTRACT
# ============================================================
def extract_data():
    print("=== Extraction des données ===")
    df = pd.read_csv(INPUT_FILE)
    print(f"Dataset brut : {df.shape[0]} lignes")
    return df


# ============================================================
#  3. TRANSFORM
# ============================================================
def transform_data(df):

    print("=== Nettoyage des données ===")
    df = df.drop_duplicates()
    df = df.fillna({
        'CustomerID': 'Unknown',
        'ProductID': 'Unknown',
        'SellerID': 'Unknown',
        'UnitPrice': 0.0,
        'Quantity': 1
    })

    print("=== Transformation des données ===")
    df["OrderDate"] = pd.to_datetime(df["OrderDate"])
    df["date_id"] = df["OrderDate"].dt.strftime("%Y%m%d").astype(int)

    df.to_csv(OUTPUT_FILE, index=False)
    print(f"Fichier transformé enregistré : {OUTPUT_FILE}")

    # Dimensions
    dim_customer = df[["CustomerID", "CustomerName", "City", "State", "Country"]].drop_duplicates()
    dim_customer = dim_customer.rename(columns={
        "CustomerID": "customer_id",
        "CustomerName": "customer_name",
        "City": "city",
        "State": "state",
        "Country": "country",
    })

    dim_product = df[["ProductID", "ProductName", "Category", "Brand", "UnitPrice"]].drop_duplicates()
    dim_product = dim_product.rename(columns={
        "ProductID": "product_id",
        "ProductName": "product_name",
        "Category": "category",
        "Brand": "brand",
        "UnitPrice": "unit_price",
    })

    dim_seller = df[["SellerID"]].drop_duplicates()
    dim_seller = dim_seller.rename(columns={"SellerID": "seller_id"})

    dim_date = pd.DataFrame({
        "date_id": df["date_id"],
        "day": df["OrderDate"].dt.day,
        "month": df["OrderDate"].dt.month,
        "year": df["OrderDate"].dt.year,
        "quarter": df["OrderDate"].dt.quarter,
    }).drop_duplicates()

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
        "ShippingCost": "shipping_cost"
    })

    return dim_customer, dim_product, dim_seller, dim_date, fact_sales


# ============================================================
#  4. LOAD (COPY)
# ============================================================
def load_dataframe_to_postgres(df, table_name, engine):
    print(f"Chargement de {table_name}...")

    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)

    with engine.raw_connection() as raw_conn:
        cursor = raw_conn.cursor()
        cursor.copy_expert(f"COPY {table_name} FROM STDIN WITH CSV", buffer)
        raw_conn.commit()
    print(f"{table_name} chargé avec succès.")


# ============================================================
#  PIPELINE ETL
# ============================================================
if __name__ == "__main__":

    initialize_schema(engine)

    df_raw = extract_data()
    dim_customer, dim_product, dim_seller, dim_date, fact_sales = transform_data(df_raw)

    load_dataframe_to_postgres(dim_customer, "dw.dim_customer", engine)
    load_dataframe_to_postgres(dim_product, "dw.dim_product", engine)
    load_dataframe_to_postgres(dim_seller, "dw.dim_seller", engine)
    load_dataframe_to_postgres(dim_date, "dw.dim_date", engine)
    load_dataframe_to_postgres(fact_sales, "dw.fact_sales", engine)

    print("=== ETL terminé avec succès ===")
