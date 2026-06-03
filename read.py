import pandas as pd

df = pd.read_parquet("data.parquet")
print(df)
print(f"\nrows: {len(df)}, cols: {list(df.columns)}")
