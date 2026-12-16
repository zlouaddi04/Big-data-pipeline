import pandas as pd

df = pd.read_parquet('../yellow_tripdata_2023-12.parquet')
print(df.shape)        # how many rows and columns
print(df.dtypes)       # column types
print(df.isnull().sum()) # existing nulls
print(df.head())