import pandas as pd


def integrar_datos(
    students: pd.DataFrame,
    historical: pd.DataFrame,
) -> pd.DataFrame:
    gold = students.merge(historical, on="student_id", how="left")
    gold["average_grade"] = (
        gold["grade"].astype(float) + gold["historical_gp"].astype(float)
    ) / 2
    return gold
