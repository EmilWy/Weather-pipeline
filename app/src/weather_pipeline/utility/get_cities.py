import csv

def load_cities_from_csv(file_path: str) -> list[dict]:
    with open(file_path, mode="r", encoding="utf-8") as csvfile:
        data = csv.DictReader(csvfile)
        return [
            {
                'city_id': row['city_id'],
                'city': row['city'],
                'country': row['country'],
                'latitude': row['latitude'],
                'longitude': row['longitude'],
            } for row in data
        ]
        