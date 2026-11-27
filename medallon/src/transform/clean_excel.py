import pandas as pd


def limpieza_data(df: pd.DataFrame) -> pd.DataFrame:
    limpio = df.copy()
    for columna in limpio.select_dtypes(include="object").columns:
        limpio[columna] = limpio[columna].astype(str).str.strip()
    limpio = limpio.drop_duplicates()
    limpio = limpio.dropna(how="all")
    return limpio
