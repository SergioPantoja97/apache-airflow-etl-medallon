import pandas as pd


def extraer_datos(ruta: str) -> pd.DataFrame:
    return pd.read_csv(ruta)
