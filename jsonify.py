import asyncio
import aiofiles
import orjson
import polars as pl
from pathlib import Path
import time


async def load_json_async(file_path: Path) -> dict:
    """Asynchronously load JSON file using orjson for faster parsing."""
    async with aiofiles.open(file_path, "rb") as file:
        content = await file.read()
        return orjson.loads(content)


async def normalize_nested_data(data: dict, column_name: str) -> pl.DataFrame:
    """Asynchronously normalize nested JSON data."""
    nested_data = []
    for key, value in data.items():
        if column_name in value and value[column_name]:
            flattened = {f"{column_name}_{k}": v for k, v in value[column_name].items()}
            flattened["mytime"] = key
            nested_data.append(flattened)

    return pl.DataFrame(nested_data) if nested_data else pl.DataFrame()


async def process_data_async(file_path: str) -> pl.DataFrame:
    """Main async function to process the JSON data efficiently."""
    # Load JSON asynchronously
    mydict = await load_json_async(Path(file_path))
    data = mydict["payload"]["chart_data"]

    # Create base dataframe, flattening rolling_atm_straddle differently
    base_data = []
    for key, value in data.items():
        row = {"mytime": key}
        # Add only non-dict values to base row
        for k, v in value.items():
            if k == "rolling_atm_straddle" and isinstance(v, dict) and v:
                # Take the first nested dict (ignore the date key)
                first_nested = next(iter(v.values())) if v else None
                if isinstance(first_nested, dict):
                    for subk, subv in first_nested.items():
                        row[f"rolling_atm_straddle_{subk}"] = subv
            elif not isinstance(v, dict):
                row[k] = v
        base_data.append(row)
    tasks = [
        normalize_nested_data(data, "iv"),
        normalize_nested_data(data, "ivp"),
    ]

    # Execute normalization tasks concurrently (rolling_atm_straddle is handled above)
    df_base = pl.DataFrame(base_data)
    df_iv, df_ivp = await asyncio.gather(*tasks)

    # Join all dataframes on 'mytime'
    result_df = df_base
    for df in [df_iv, df_ivp]:
        if not df.is_empty():
            result_df = result_df.join(df, on="mytime", how="left")

    return result_df


async def main():
    """Main async function."""
    start_time = time.perf_counter()

    file_path = r"C:\Users\zp2117\Work non ondrive\entry\go-clickhouse-json\testdata\option_chain.json"
    df = await process_data_async(file_path)

    end_time = time.perf_counter()

    print(f"Processing completed in {end_time - start_time:.4f} seconds")
    print(f"DataFrame shape: {df.shape}")
    print(df.head())
    # df.write_csv("processed_data.csv")
    print(df.columns)


if __name__ == "__main__":
    asyncio.run(main())
