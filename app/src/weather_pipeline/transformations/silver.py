from weather_pipeline.storage.db_control_table import get_bronze_files_to_transform_to_silver
import os
from pathlib import Path

def get_files_sizes(files:list[tuple[Path]])->int:
    return [
        (os.path.getsize(file / 'weather.parquet')/1024/1024, file) 
        for file in files
    ]


def devide_tasks_based_on_file_sizes(unprocessed_files:list[tuple[Path]])->list[list[Path]]:
    workers=[]
    worker_sizes=[]

    for size, file in sorted(unprocessed_files, reverse=True):
        for i, current_size in enumerate(worker_sizes):
            if current_size + size <= 5.0: # 5Mb
                workers[i].append(file)
                worker_sizes[i] += size
                break
        else:
            workers.append([file])
            worker_sizes.append(size)

    return workers
