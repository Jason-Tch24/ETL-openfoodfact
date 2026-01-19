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


def _row(cur, sql):
    cur.execute(sql)
    return cur.fetchone()


def test_quality_null_rates_are_reasonable():
    cnx = _connect()
    cur = cnx.cursor()

    n_total, n_null_ns = _row(cur, """
        SELECT COUNT(*) AS n_total,
               SUM(nutriscore_grade IS NULL) AS n_null
        FROM fact_nutrition_snapshot;
    """)

    n_total2, n_null_energy = _row(cur, """
        SELECT COUNT(*) AS n_total,
               SUM(energy_kcal_100g IS NULL) AS n_null
        FROM fact_nutrition_snapshot;
    """)

    n_total3, n_null_brand = _row(cur, """
        SELECT COUNT(*) AS n_total,
               SUM(brand_sk IS NULL) AS n_null
        FROM dim_product
        WHERE is_current=1;
    """)

    assert n_total == n_total2
    assert n_total == 83330

    pct_ns = 100.0 * (float(n_null_ns) / float(n_total))
    pct_energy = 100.0 * (float(n_null_energy) / float(n_total))
    pct_brand = 100.0 * (float(n_null_brand) / float(n_total3))



    # bornes larges mais réalistes (OFF est incomplet)
    assert 0 <= pct_ns <= 95, f"Nutriscore null rate too extreme: {pct_ns:.2f}%"
    assert 0 <= pct_energy <= 95, f"Energy null rate too extreme: {pct_energy:.2f}%"
    assert 0 <= pct_brand <= 95, f"Brand null rate too extreme: {pct_brand:.2f}%"

    cur.close()
    cnx.close()
