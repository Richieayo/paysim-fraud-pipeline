FROM apache/airflow:3.0.2

# dbt lives in its own venv: dbt-core needs click>=8.3, Airflow pins click<8.3.
# Installing both into one environment silently breaks the Airflow CLI (Project 2 lesson 1).
USER root
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.6 dbt-bigquery==1.12.1 \
 && chown -R airflow:root /opt/dbt-venv
USER airflow
