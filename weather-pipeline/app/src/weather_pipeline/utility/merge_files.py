import calendar
import gzip
import json
import shutil
from pathlib import Path
from typing import Literal

import pandas as pd
import weather_pipeline.files_config.files_locations as wp_loc
from weather_pipeline.storage.db_control_table import (
    deactivate_whole_batch_based_on_folder_name,
)


def get_previous_files(year: int, base_path: Path, filename: str, month: int | None = None) -> tuple[list[Path], int, int | None]:
    previous_month = None

    if month is None:
        previous_year = year - 1
    elif month == 1:
        previous_year = year - 1
        previous_month = 12
    else:
        previous_year = year
        previous_month = month - 1

    previous_dir = base_path / f"year={previous_year}"

    if previous_month is not None:
        previous_dir /= f"month={previous_month:02d}"

    if not previous_dir.exists():
        return [], previous_year, previous_month

    # Sprawdzanie kompletności miesiąca, jak brakuje dni to usuń i dezatywuj w control_table
    # będzie dodany cały rok w kolejnej iteracji
    if month is not None:
        expected_days = calendar.monthrange(
            previous_year, previous_month
        )[1]

        existing_days = {
            int(path.name.split("=")[1])
            for path in previous_dir.glob("day=*")
            if path.is_dir()
        }

        if len(existing_days) != expected_days:
            shutil.rmtree(previous_dir)
            deactivate_whole_batch_based_on_folder_name(previous_dir)
            return [], previous_year, previous_month

        pattern = f"day=*/{filename}"

    # Sprawdzanie kompletności roku, jak brakuje miesięcy to usuń i dezatywuj w control_table
    # będzie dodany cały rok w kolejnej iteracji
    else:
        existing_months = {
            int(path.name.split("=")[1])
            for path in previous_dir.glob("month=*")
            if path.is_dir()
        }

        if len(existing_months) != 12:
            shutil.rmtree(previous_dir)
            deactivate_whole_batch_based_on_folder_name(previous_dir)
            return [], previous_year, None

        pattern = f"month=*/{filename}"

    files = list(previous_dir.glob(pattern))
    return files, previous_year, previous_month

def merge_json_files(files: list[Path]) -> list[dict]:
    merged_data = []
    for file_path in files:
        with gzip.open(file_path, "rt", encoding="utf-8") as file:
            merged_data.extend(json.load(file))
    return merged_data

def merge_parquet_files(files: list[Path]) -> pd.DataFrame:
    frames = [
        pd.read_parquet(file_path)
        for file_path in files
    ]
    return pd.concat(frames, ignore_index=True)

def merge_prev_folder(source: Literal['open_meteo', 'bronze'], year:int, month:int | None=None):
    sources = {
        "open_meteo": {
            "base_path": wp_loc.SOURCE_LOCATION['Path'],
            "filename": wp_loc.SOURCE_LOCATION['file'],
            "merge_func": merge_json_files,
        },
        "bronze": {
            "base_path": wp_loc.BRONZE_LOCATION['Path'],
            "filename": wp_loc.BRONZE_LOCATION['file'],
            "merge_func": merge_parquet_files,
        },
    }

    if source not in sources:
        raise ValueError(f"Unknown source: {source}")

    files, prev_year, prev_month = get_previous_files(
        year=year,
        base_path=sources[source]["base_path"],
        filename=sources[source]["filename"],
        month=month,
    )
    if not files:
        return None

    print(f"Merging {source}: {files[0].parent}")

    merged_data = sources[source]["merge_func"](files)
    return merged_data, prev_year, prev_month