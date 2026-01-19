import os
import mysql.connector

MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3307"))
MYSQL_DB = os.getenv("MYSQL_DB", "off_dm")
MYSQL_USER = os.getenv("MYSQL_USER", "off_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "off_pass")


def _connect():
    return mysql.connector.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
    )


def _scalar(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def test_tables_exist_and_counts():
    cnx = _connect()
    cur = cnx.cursor()

    tables = set()
    cur.execute("SHOW TABLES;")
    for (t,) in cur.fetchall():
        tables.add(t)

    expected = {"dim_time", "dim_brand", "dim_category", "dim_product", "fact_nutrition_snapshot"}
    missing = expected - tables
    assert not missing, f"Missing tables in MySQL: {missing}"

    n_time = _scalar(cur, "SELECT COUNT(*) FROM dim_time;")
    n_brand = _scalar(cur, "SELECT COUNT(*) FROM dim_brand;")
    n_cat = _scalar(cur, "SELECT COUNT(*) FROM dim_category;")
    n_prod_current = _scalar(cur, "SELECT COUNT(*) FROM dim_product WHERE is_current=1;")
    n_fact = _scalar(cur, "SELECT COUNT(*) FROM fact_nutrition_snapshot;")

    assert n_time > 0
    assert n_brand > 0
    assert n_cat > 0
    assert n_prod_current > 0
    assert n_fact > 0

    # attendu par ton run actuel
    assert n_prod_current == 83330, f"Unexpected dim_product current count: {n_prod_current}"
    assert n_fact == 83330, f"Unexpected fact count: {n_fact}"

    rows_total = _scalar(cur, "SELECT COUNT(*) FROM fact_nutrition_snapshot;")
    rows_unique = _scalar(cur, "SELECT COUNT(DISTINCT CONCAT(product_sk,'-',time_sk)) FROM fact_nutrition_snapshot;")
    assert rows_total == rows_unique, f"Uniqueness violated: total={rows_total}, unique={rows_unique}"

    cur.close()
    cnx.close()
