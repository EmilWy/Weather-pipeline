# To look into parquet file in docker container, run the following command:
# docker compose run --rm python-app python -c "import pyarrow.parquet as pq; print(pq.read_table('data/bronze/initial_load/year=2005/weather_2005.parquet').slice(0, 1).to_pandas().to_string(index=False))"

# To initialize postrgres/....sql files for table/schema creation:
# Get-Content postgres/init/{file_name}}.sql | docker exec -i weather-database psql -U postgres -d weather_database


