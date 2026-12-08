from pathlib import Path


def create_file_path(dict_base:Path, file_base:str, year:int, month:int=None, day:int=None)->Path:
    if day is not None:
            file_location = dict_base / f"year={year}" / f"month={month:02d}" / f"day={day:02d}" / file_base
    elif month is not None:
        file_location = dict_base / f"year={year}" / f"month={month:02d}" / file_base
    else:
        file_location = dict_base / f"year={year}" / file_base
    return file_location