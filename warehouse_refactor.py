#!/usr/bin/env python3
"""
warehouse_refactor.py
ETL refactorisé : Amazon.csv -> PostgreSQL (dimensions + fact)
- UPSERT dimensions (batch)
- COPY fact_sales from memory (StringIO)
- Logging, validation, transactions
"""

import logging
import sys
from pathlib import Path
import io
import time

import pandas as pd
from sqlalchemy import create_engine, text, MetaData
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError

# -----------------------
# CONFIGURATION
# -----------------------
# Adapte ces paramètres
PG_USER = "amazone"
PG_PASSWORD = "Audrey01"
PG_HOST = "localhost"
PG_PORT = "5432"
PG_DB = "warehouse"

# Chemin relatif au script
BASE_DIR = Path(__file__).parent
CSV_PATH = BASE_DIR / "data" / "Amazon.csv"

# Paramètres ETL
UPSERT_BATCH_SIZE = 1000

# Logging
LOG_LEVEL = logging.INFO
LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"

# -----------------------
# Setup logging & engine
# -----------------------
logging.basicConfig(stream=sys.stdout, level=LOG_LEVEL, format=LOG_FORMAT)
logger = logging.getLogger("warehouse_etl")

ENGINE_URL = f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
engine = create_engine(ENGINE_URL, pool_pre_ping=True)

# -----------------------
# UTILITAIRES
# -----------------------
REQUIRED_COLUMNS = [
    "OrderID", "OrderDate", "CustomerID", "CustomerName", "ProductID",
    "ProductName", "Category", "Brand", "Quantity", "UnitPrice",
    "Discount", "Tax", "ShippingCost", "TotalAmount", "PaymentMethod",
    "OrderStatus", "City", "State", "Country", "SellerID"
]


def fail(msg, exc=None):
    logger.error(msg)
    if exc:
        logger.exception(exc)
    sys.exit(1)


# -----------------------
# 1. Lecture du CSV & validations de base
# -----------------------
def extract(csv_path: Path) -> pd.DataFrame:
    logger.info("Extraction: lecture du CSV %s", csv_path)
    if not csv_path.exists():
        fail(f"Fichier introuvable : {csv_path}")

    try:
        df = pd.read_csv(csv_path)
    except Exception as e:
        fail("Impossible de lire le CSV", e)

    logger.info("CSV lu : %d lignes, %d colonnes", df.shape[0], df.shape[1])

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        fail(f"Colonnes obligatoires manquantes dans le CSV : {missing}")

    return df


# -----------------------
# 2. Transformations : nettoyages, dimensions, fact
# -----------------------
def transform(df: pd.DataFrame):
    logger.info("Transformation: nettoyage et préparation des dimensions/fact")

    # Normaliser dates + date_id (YYYYMMDD as int)
    df["OrderDate"] = pd.to_datetime(df["OrderDate"], errors="coerce")
    n_null_dates = df["OrderDate"].isna().sum()
    if n_null_dates:
        logger.warning("OrderDate contient %d valeurs non parseables -> elles seront exclues", n_null_dates)
    df = df.dropna(subset=["OrderDate"]).copy()
    df["date_id"] = df["OrderDate"].dt.strftime("%Y%m%d").astype(int)

    # Calculs KPI intermédiaires (optionnel mais utile)
    df["ca_brut"] = df["Quantity"] * df["UnitPrice"]
    df["remise"] = df["ca_brut"] * df["Discount"]
    df["ca_net"] = df["ca_brut"] - df["remise"]
    df["taxes_calc"] = df["ca_net"] * df["Tax"]
    df["ca_final"] = df["ca_net"] + df["taxes_calc"] + df["ShippingCost"]

    # ---------------- Dimensions
    dim_customer = df[["CustomerID", "CustomerName", "City", "State", "Country"]].drop_duplicates().copy()
    dim_customer.columns = ["customer_id", "customer_name", "city", "state", "country"]

    dim_product = df[["ProductID", "ProductName", "Category", "Brand", "UnitPrice"]].drop_duplicates().copy()
    dim_product.columns = ["product_id", "product_name", "category", "brand", "unit_price"]

    dim_seller = df[["SellerID"]].drop_duplicates().copy()
    dim_seller.columns = ["seller_id"]

    dim_date = df[["date_id", "OrderDate"]].drop_duplicates().copy()
    # enrichir la table date
    dim_date["day"] = dim_date["OrderDate"].dt.day
    dim_date["month"] = dim_date["OrderDate"].dt.month
    dim_date["year"] = dim_date["OrderDate"].dt.year
    dim_date["quarter"] = dim_date["OrderDate"].dt.quarter
    dim_date = dim_date.drop(columns=["OrderDate"])

    # ---------------- Fact table (sélection explicite des colonnes attendues)
    fact_sales = df.rename(columns={
        "OrderID": "order_id",
        "CustomerID": "customer_id",
        "ProductID": "product_id",
        "SellerID": "seller_id",
        # date_id existe déjà
        "Quantity": "quantity",
        "UnitPrice": "unit_price",
        "Discount": "discount",
        "Tax": "tax",
        "ShippingCost": "shipping_cost",
        "TotalAmount": "total_amount",
        "PaymentMethod": "payment_method",
        "OrderStatus": "order_status"
    })

    # On s'assure que date_id est int et présent
    cols_expected = [
        "order_id", "customer_id", "product_id", "seller_id", "date_id",
        "quantity", "unit_price", "discount", "tax", "shipping_cost",
        "total_amount", "payment_method", "order_status"
    ]

    missing_fact_cols = [c for c in cols_expected if c not in fact_sales.columns]
    if missing_fact_cols:
        fail("Colonnes attendues manquantes pour la fact table: " + ", ".join(missing_fact_cols))

    fact_sales = fact_sales[cols_expected].copy()

    # Nettoyage minimal de types
    fact_sales["quantity"] = pd.to_numeric(fact_sales["quantity"], errors="coerce").fillna(0).astype(int)
    for col in ["unit_price", "discount", "tax", "shipping_cost", "total_amount"]:
        fact_sales[col] = pd.to_numeric(fact_sales[col], errors="coerce").fillna(0.0)

    logger.info("Transform terminé : dim_customer=%d dim_product=%d dim_seller=%d dim_date=%d fact=%d",
                len(dim_customer), len(dim_product), len(dim_seller), len(dim_date), len(fact_sales))

    return {
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_seller": dim_seller,
        "dim_date": dim_date,
        "fact_sales": fact_sales
    }


# -----------------------
# 3. Création des tables (DDL minimal)
# -----------------------
def create_tables():
    logger.info("Création des tables si inexistantes")
    with engine.begin() as con:
        # dim_customer
        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_customer (
            customer_id TEXT PRIMARY KEY,
            customer_name TEXT,
            city TEXT,
            state TEXT,
            country TEXT
        );"""))
        # dim_product
        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_product (
            product_id TEXT PRIMARY KEY,
            product_name TEXT,
            category TEXT,
            brand TEXT,
            unit_price DOUBLE PRECISION
        );"""))
        # dim_seller
        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_seller (
            seller_id TEXT PRIMARY KEY
        );"""))
        # dim_date
        con.execute(text("""
        CREATE TABLE IF NOT EXISTS dim_date (
            date_id INT PRIMARY KEY,
            day INT,
            month INT,
            year INT,
            quarter INT
        );"""))
        # fact_sales
        con.execute(text("""
        CREATE TABLE IF NOT EXISTS fact_sales (
            sale_id SERIAL PRIMARY KEY,
            order_id TEXT NOT NULL,
            customer_id TEXT,
            product_id TEXT,
            seller_id TEXT,
            date_id INT REFERENCES dim_date(date_id),
            quantity INT,
            unit_price DOUBLE PRECISION,
            discount DOUBLE PRECISION,
            tax DOUBLE PRECISION,
            shipping_cost DOUBLE PRECISION,
            total_amount DOUBLE PRECISION,
            payment_method TEXT,
            order_status TEXT
        );"""))
    logger.info("DDL OK")


# -----------------------
# 4. UPSERT batch pour dimensions (ON CONFLICT DO UPDATE)
# -----------------------
def upsert_batch(table_name: str, df_dim: pd.DataFrame, batch_size: int = UPSERT_BATCH_SIZE):
    """
    Upsert en batch en utilisant sqlalchemy.dialects.postgresql.insert
    Met à jour toutes les colonnes (sauf la PK).
    """
    if df_dim.empty:
        logger.info("Aucune ligne à upserter pour %s", table_name)
        return

    meta = MetaData()
    meta.reflect(engine, only=[table_name])
    table = meta.tables.get(table_name)
    if table is None:
        fail(f"Table {table_name} inexistante dans la base")

    pk_cols = [c.name for c in table.primary_key]
    if not pk_cols:
        fail(f"Table {table_name} n'a pas de clé primaire déclarée")

    conflict_col = pk_cols[0]

    records = df_dim.to_dict(orient="records")

    start = time.time()
    inserted = 0
    with engine.begin() as conn:
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            stmt = insert(table).values(batch)
            # Construire la map des colonnes à mettre à jour (exclude PK)
            update_cols = {c.name: stmt.excluded[c.name] for c in table.columns if c.name != conflict_col}
            stmt = stmt.on_conflict_do_update(index_elements=[conflict_col], set_=update_cols)
            try:
                result = conn.execute(stmt)
                inserted += len(batch)
            except SQLAlchemyError as e:
                logger.exception("Erreur upsert batch %s (rows %d-%d)", table_name, i, i+len(batch))
                raise
    elapsed = time.time() - start
    logger.info("Upsert %s terminé (%d rows) en %.2fs", table_name, inserted, elapsed)


# -----------------------
# 5. COPY fact_sales depuis un DataFrame (StringIO)
# -----------------------
def copy_from_dataframe(df: pd.DataFrame, table_name: str):
    """
    COPY from memory to PostgreSQL using psycopg2 cursor obtained from engine.raw_connection()
    Note: header=True, delimiter=',' ; column order in CSV must match table columns provided in COPY statement.
    """
    if df.empty:
        logger.info("Aucune ligne dans %s : copy ignoré", table_name)
        return

    # Le COPY demandera explicitement les colonnes dans le bon ordre
    columns = [
        "order_id", "customer_id", "product_id", "seller_id", "date_id",
        "quantity", "unit_price", "discount", "tax", "shipping_cost",
        "total_amount", "payment_method", "order_status"
    ]

    # Vérifier présence colonnes
    missing = [c for c in columns if c not in df.columns]
    if missing:
        fail(f"Colonnes manquantes dans DataFrame pour COPY: {missing}")

    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=True, columns=columns)
    buffer.seek(0)

    # Utiliser raw_connection pour accéder au curseur psycopg2
    conn_raw = engine.raw_connection()
    try:
        cur = conn_raw.cursor()
        copy_sql = f"COPY fact_sales ({', '.join(columns)}) FROM STDIN WITH CSV HEADER DELIMITER ','"
        logger.info("Execution COPY vers %s (lignes=%d)", table_name, len(df))
        cur.copy_expert(copy_sql, buffer)
        conn_raw.commit()
        logger.info("COPY terminé avec succès")
    except Exception as e:
        conn_raw.rollback()
        logger.exception("Erreur COPY")
        raise
    finally:
        cur.close()
        conn_raw.close()


# -----------------------
# 6. Validation post-load
# -----------------------
def validate_load(df_fact: pd.DataFrame):
    logger.info("Validation post-load : comparaison compte local vs base")
    # compter lignes fact_sales dans la base
    with engine.connect() as conn:
        res = conn.execute(text("SELECT COUNT(*) AS cnt FROM fact_sales"))
        db_count = int(res.scalar() or 0)
    local_count = len(df_fact)
    logger.info("Lignes local (pré-COPY)=%d  |  lignes en base fact_sales=%d", local_count, db_count)
    # on ne vais pas automatiquement comparer identifiants mais on affiche un warning si écart
    if db_count < local_count:
        logger.warning("Attention: la base contient moins de lignes que le DataFrame local (possible rollback ou erreur)")
    else:
        logger.info("Validation sommaire OK")


# -----------------------
# MAIN
# -----------------------
def main():
    logger.info("=== ETL START ===")
    df_raw = extract(CSV_PATH)
    tables = transform(df_raw)
    create_tables()

    # UPSERT dims
    try:
        upsert_batch("dim_customer", tables["dim_customer"])
        upsert_batch("dim_product", tables["dim_product"])
        upsert_batch("dim_seller", tables["dim_seller"])
        upsert_batch("dim_date", tables["dim_date"])
    except Exception as e:
        fail("Erreur lors de l'UPSERT des dimensions", e)

    # COPY fact
    try:
        copy_from_dataframe(tables["fact_sales"], "fact_sales")
    except Exception as e:
        fail("Erreur lors du COPY de la fact table", e)

    # Validation basique
    validate_load(tables["fact_sales"])

    logger.info("=== ETL FINI ===")


if __name__ == "__main__":
    main()
