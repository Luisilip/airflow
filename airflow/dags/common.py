import hashlib
from datetime import datetime

import numpy as np
import pandas as pd
from airflow.datasets import Dataset
from airflow.hooks.base import BaseHook
from sqlalchemy import create_engine, text

MSSQL_CONN_ID = "adventureworks_mssql"
POSTGRES_CONN_ID = "dw_postgres"

# Dataset compartilhado entre as duas DAGs. Fica aqui (e não dentro de uma
# das DAGs) para evitar que uma DAG precise importar a outra só para
# enxergar essa constante - isso faria o Airflow processar o arquivo da
# primeira DAG duas vezes.
DIMENSIONS_READY = Dataset("dw://adventureworks/dimensions_ready")


def get_mssql_engine():
    c = BaseHook.get_connection(MSSQL_CONN_ID)
    url = (
        f"mssql+pyodbc://{c.login}:{c.password}@{c.host}/{c.schema}"
        f"?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
    )
    return create_engine(url)


def get_postgres_engine():
    c = BaseHook.get_connection(POSTGRES_CONN_ID)
    url = f"postgresql+psycopg2://{c.login}:{c.password}@{c.host}:{c.port}/{c.schema}"
    return create_engine(url)


def row_hash(row: pd.Series, cols: list) -> str:
    raw = "|".join(str(row[c]) for c in cols)
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def clean_value(v):
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, float) and pd.isna(v):
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    return v


def sanitize_row(row: pd.Series) -> dict:
    return {k: clean_value(v) for k, v in row.to_dict().items()}


def get_watermark(dw_engine, table_name: str) -> datetime:
    with dw_engine.connect() as conn:
        result = conn.execute(
            text("SELECT last_watermark FROM dw.etl_control WHERE source_table = :t"),
            {"t": table_name},
        ).fetchone()
    return result[0] if result else datetime(1900, 1, 1)


def set_watermark(dw_engine, table_name: str, new_watermark, run_id: str, status: str):
    with dw_engine.begin() as conn:
        conn.execute(
            text("""
                UPDATE dw.etl_control
                   SET last_watermark = :wm, last_dag_run_id = :rid,
                       last_run_status = :st, last_run_at = now()
                 WHERE source_table = :t
            """),
            {"wm": new_watermark, "rid": run_id, "st": status, "t": table_name},
        )


def load_current_dimension(df, dw_engine, table, key_column, columns, has_current=True):
    if df.empty:
        return 0
    names = ", ".join(columns)
    values = ", ".join(f":{c}" for c in columns)
    assignments = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c != key_column)
    conflict = f"({key_column})" + (" WHERE is_current = TRUE" if has_current else "")
    sql = text(f"INSERT INTO {table} ({names}) VALUES ({values}) ON CONFLICT {conflict} DO UPDATE SET {assignments}")
    with dw_engine.begin() as conn:
        for _, row in df.iterrows():
            conn.execute(sql, {c: clean_value(row[c]) for c in columns})
    return len(df)
