from pathlib import Path

import pandas as pd


def cargar_datos(df: pd.DataFrame) -> int:
    destino = Path("/opt/airflow/medallon/data/gold")
    destino.mkdir(parents=True, exist_ok=True)
    salida = destino / "warehouse_students.csv"
    df.to_csv(salida, index=False)
    return len(df)
