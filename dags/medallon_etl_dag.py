from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from airflow.sdk import DAG, task


PROJECT_DIR = Path("/opt/airflow/medallon")
sys.path.insert(0, str(PROJECT_DIR))


with DAG(
    dag_id="medallon_etl_students",
    description="Pipeline ETL Medallion: Bronze -> Silver -> Gold -> Load",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "medallion", "students"],
) as dag:

    @task
    def validar_bronze():
        print("Validando capa Bronze...")
        archivo_basic = PROJECT_DIR / "data" / "bronze" / "students_basic.csv"
        archivo_historical = (
            PROJECT_DIR / "data" / "bronze" / "students_historical_gp.csv"
        )

        if not archivo_basic.exists():
            raise FileNotFoundError(f"No existe {archivo_basic}")
        if not archivo_historical.exists():
            raise FileNotFoundError(f"No existe {archivo_historical}")

        df_basic = pd.read_csv(archivo_basic)
        df_historical = pd.read_csv(archivo_historical)
        print(f"Students Basic: {df_basic.shape}")
        print(f"Students Historical: {df_historical.shape}")
        print("Bronze validado correctamente")

    @task
    def transformar_a_silver():
        print("Transformando Bronze hacia Silver...")
        from src.extract.extract_excel import extraer_datos
        from src.transform.clean_excel import limpieza_data

        bronze_dir = PROJECT_DIR / "data" / "bronze"
        silver_dir = PROJECT_DIR / "data" / "silver"
        silver_dir.mkdir(parents=True, exist_ok=True)

        students_basic = extraer_datos(
            str(bronze_dir / "students_basic.csv")
        )
        students_historical = extraer_datos(
            str(bronze_dir / "students_historical_gp.csv")
        )

        limpieza_basic = limpieza_data(students_basic)
        limpieza_historical = limpieza_data(students_historical)

        limpieza_basic.to_csv(silver_dir / "silver_students.csv", index=False)
        limpieza_historical.to_csv(
            silver_dir / "silver_historical.csv", index=False
        )
        print("Silver generado correctamente")

    @task
    def integrar_a_gold():
        print("Construyendo capa Gold...")
        from src.transform.gold_data import integrar_datos

        silver_dir = PROJECT_DIR / "data" / "silver"
        gold_dir = PROJECT_DIR / "data" / "gold"
        gold_dir.mkdir(parents=True, exist_ok=True)

        students = pd.read_csv(silver_dir / "silver_students.csv")
        historical = pd.read_csv(silver_dir / "silver_historical.csv")
        df_gold = integrar_datos(students, historical)
        df_gold.to_csv(gold_dir / "gold_data.csv", index=False)

        print(f"Gold generado correctamente: {df_gold.shape}")

    @task
    def cargar_datawarehouse():
        print("Iniciando carga...")
        from src.load.load_datawarehouse import cargar_datos

        gold_file = PROJECT_DIR / "data" / "gold" / "gold_data.csv"
        df_gold = pd.read_csv(gold_file)
        total = cargar_datos(df_gold)
        print(f"Carga terminada: {total} registros")

    bronze = validar_bronze()
    silver = transformar_a_silver()
    gold = integrar_a_gold()
    load = cargar_datawarehouse()

    bronze >> silver >> gold >> load
