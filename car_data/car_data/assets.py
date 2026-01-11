import dagster as dg
import duckdb
import polars as pl
 
 
CSV_URL = "https://raw.githubusercontent.com/Azure/carprice/refs/heads/master/dataset/carprice.csv"
CSV_PATH = "data/carprice.csv"

DUCK_DB_PATH = "data/car_data.duckdb"
TABLE_NAME = "avg_price_per_brand"

@dg.asset
def car_data(context: dg.AssetExecutionContext):
    """Download the csv directly with polars and store it locally."""
    
    context.log.info("Downloading CSV file.")
    df = pl.read_csv(CSV_URL)
    df = df.with_columns([
        pl.col('normalized-losses').cast(pl.Float64, strict=False), # strict false ->invalid casts will be null
        pl.col('price').cast(pl.Float64, strict=False),
    ])
    df.write_csv(CSV_PATH)
    
@dg.asset(deps=[car_data])
def avg_price_table(context: dg.AssetExecutionContext):
    """Computes average price and stores in in duckdb"""
    context.log.info("Creating aggregated Duckdb table.")   
    df = pl.read_csv(CSV_PATH)
    df = df.drop_nulls(subset=['price'])

#compute average price per brand average_price-
    average_price_df = df.group_by("make").agg(
    pl.col("price").mean().alias("average_price"))
 
#store in duckdb
#convert to tuple
    data = [(row["make"],row["average_price"]) for row in average_price_df.to_dicts()]
    
    with duckdb.connect(DUCK_DB_PATH) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {TABLE_NAME}")
        conn.execute(f"CREATE TABLE {TABLE_NAME} (make TEXT, average_price DOUBLE)")  
        
        #insert data
        conn.executemany(f"INSERT INTO {TABLE_NAME}(make, average_price) VALUES (?, ?)", data)
                     