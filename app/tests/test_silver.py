from pathlib import Path
import pytest
from weather_pipeline.transformations.silver import get_files_sizes, devide_tasks_based_on_file_sizes

def test_files_sizes():
    file_1 = (Path('data/bronze/initial_load/year=2025'))
    file_2 = (Path('data/bronze/initial_load/year=2024'))
    
    files_with_sizes = get_files_sizes([file_1, file_2])
    
    assert files_with_sizes[0][1] == file_1
    assert type(files_with_sizes[0][0]) == float

def test_worker_assigment_based_on_file_sizes():
    files_with_sizes = [
        (100.0, Path('data/bronze/initial_load/year=2021')),
        (20.0, Path('data/bronze/initial_load/year=2022')),
        (40.0, Path('data/bronze/initial_load/year=2023')),
        (9.0, Path('data/bronze/initial_load/year=2024')),
        (10.0, Path('data/bronze/initial_load/year=2025')),
    ]
    
    result = devide_tasks_based_on_file_sizes(files_with_sizes)
    assert len(result) == 4