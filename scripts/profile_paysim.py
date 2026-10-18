"""Profile the PaySim CSV before designing the producer and streaming job."""
import os

import duckdb

csv_path = os.environ["PAYSIM_CSV"]
con = duckdb.connect()
con.execute(f"CREATE VIEW tx AS SELECT * FROM read_csv_auto('{csv_path}')")


def show(title: str, sql: str) -> None:
    print(f"\n== {title} ==")
    print(con.sql(sql))


show("Shape", "SELECT COUNT(*) AS rows, MIN(step) AS first_step, MAX(step) AS last_step FROM tx")
show("Columns", "DESCRIBE tx")
show("Fraud by type", """
    SELECT type, COUNT(*) AS n, SUM(isFraud) AS frauds,
           ROUND(100.0 * AVG(isFraud), 3) AS fraud_pct
    FROM tx GROUP BY type ORDER BY n DESC""")
show("Account reuse", """
    SELECT 'nameOrig' AS col, COUNT(*) AS rows, COUNT(DISTINCT nameOrig) AS distinct_accounts FROM tx
    UNION ALL
    SELECT 'nameDest', COUNT(*), COUNT(DISTINCT nameDest) FROM tx""")
show("Transactions per origin account", """
    SELECT n_tx, COUNT(*) AS accounts
    FROM (SELECT nameOrig, COUNT(*) AS n_tx FROM tx GROUP BY nameOrig)
    GROUP BY n_tx ORDER BY n_tx""")
show("Rows per step (1 step = 1 simulated hour)", """
    SELECT MIN(c) AS min_rows, MEDIAN(c) AS median_rows, MAX(c) AS max_rows
    FROM (SELECT step, COUNT(*) AS c FROM tx GROUP BY step)""")
show("Built-in flag vs real fraud", """
    SELECT isFlaggedFraud, isFraud, COUNT(*) AS n FROM tx GROUP BY ALL ORDER BY ALL""")
show("Origin balance mismatches", """
    SELECT COUNT(*) FILTER (WHERE ROUND(oldbalanceOrg - amount, 2) <> ROUND(newbalanceOrig, 2)) AS mismatches,
           COUNT(*) AS total
    FROM tx""")