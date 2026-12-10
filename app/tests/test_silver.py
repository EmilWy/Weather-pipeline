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
        (10.0, Path('data/bronze/initial_load/year=2021')),
        (2.0, Path('data/bronze/initial_load/year=2022')),
        (4.0, Path('data/bronze/initial_load/year=2023')),
        (1.1, Path('data/bronze/initial_load/year=2024')),
        (1.0, Path('data/bronze/initial_load/year=2025')),
    ]
    expected = [
        [Path('data/bronze/initial_load/year=2021')], 
        [Path('data/bronze/initial_load/year=2023'), Path('data/bronze/initial_load/year=2025')],
        [Path('data/bronze/initial_load/year=2022'), Path('data/bronze/initial_load/year=2024')],
    ]
    result = devide_tasks_based_on_file_sizes(files_with_sizes)
    print(result)
    print(expected)
    assert result == expected