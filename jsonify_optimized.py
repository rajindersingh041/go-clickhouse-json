import asyncio
import json
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Any


async def load_json_async(file_path: Path) -> dict:
    """Asynchronously load JSON file."""
    loop = asyncio.get_event_loop()
    with ThreadPoolExecutor() as executor:

        def read_json():
            with open(file_path, "r") as file:
                return json.load(file)

        return await loop.run_in_executor(executor, read_json)


async def normalize_nested_data(
    data: Dict[str, Any], column_name: str
) -> List[Dict[str, Any]]:
    """Asynchronously normalize nested JSON data."""
    loop = asyncio.get_event_loop()

    def process_nested():
        nested_data = []
        for key, value in data.items():
            if column_name in value and value[column_name]:
                flattened = {
                    f"{column_name}_{k}": v for k, v in value[column_name].items()
                }
                flattened["mytime"] = key
                nested_data.append(flattened)
        return nested_data

    with ThreadPoolExecutor() as executor:
        return await loop.run_in_executor(executor, process_nested)


def merge_dicts_on_key(
    base_data: List[Dict], *nested_data_lists: List[List[Dict]], key: str = "mytime"
) -> List[Dict]:
    """Efficiently merge multiple lists of dictionaries on a common key."""
    # Create lookup dictionaries for faster merging
    lookup_dicts = []
    for nested_list in nested_data_lists:
        lookup = {item[key]: item for item in nested_list}
        lookup_dicts.append(lookup)

    # Merge all data
    result = []
    for item in base_data:
        merged_item = item.copy()
        key_value = item[key]

        for lookup in lookup_dicts:
            if key_value in lookup:
                nested_item = lookup[key_value].copy()
                nested_item.pop(key, None)  # Remove duplicate key
                merged_item.update(nested_item)

        result.append(merged_item)

    return result


async def process_data_async(file_path: str) -> List[Dict[str, Any]]:
    """Main async function to process the JSON data efficiently."""
    # Load JSON asynchronously
    mydict = await load_json_async(Path(file_path))
    data = mydict["payload"]["chart_data"]

    # Create base data with only non-nested columns
    base_data = []
    for key, value in data.items():
        row = {"mytime": key}
        # Add only non-dict values to base row
        for k, v in value.items():
            if not isinstance(v, dict):
                row[k] = v
        base_data.append(row)

    # Create tasks for parallel processing of nested data
    tasks = [
        normalize_nested_data(data, "iv"),
        normalize_nested_data(data, "ivp"),
        normalize_nested_data(data, "rolling_atm_straddle"),
    ]

    # Execute all normalization tasks concurrently
    iv_data, ivp_data, rolling_atm_data = await asyncio.gather(*tasks)

    # Clean rolling_atm column names (remove prefix)
    for item in rolling_atm_data:
        new_item = {"mytime": item["mytime"]}
        for k, v in item.items():
            if k != "mytime":
                # Extract last part after underscore
                new_key = k.split("_")[-1]
                new_item[new_key] = v
        # Update in place
        item.clear()
        item.update(new_item)

    # Merge all data efficiently
    result = merge_dicts_on_key(base_data, iv_data, ivp_data, rolling_atm_data)

    return result


def print_data_summary(data: List[Dict[str, Any]]):
    """Print a summary of the processed data."""
    if not data:
        print("No data processed")
        return

    print(f"Total records: {len(data)}")
    print(f"Columns: {len(data[0])}")
    print(f"Column names: {list(data[0].keys())}")
    print("\nFirst 3 records:")
    for i, record in enumerate(data[:3]):
        print(f"Record {i + 1}:")
        for k, v in record.items():
            if isinstance(v, (int, float)):
                print(f"  {k}: {v}")
            else:
                print(f"  {k}: {str(v)[:50]}{'...' if len(str(v)) > 50 else ''}")
        print()


async def main():
    """Main async function."""
    start_time = time.perf_counter()

    file_path = r"C:\Users\zp2117\Work non ondrive\entry\go-clickhouse-json\testdata\option_chain.json"

    try:
        processed_data = await process_data_async(file_path)
        end_time = time.perf_counter()

        print(f"Processing completed in {end_time - start_time:.4f} seconds")
        print_data_summary(processed_data)

    except Exception as e:
        print(f"Error processing data: {e}")


if __name__ == "__main__":
    asyncio.run(main())
