import requests

API_URL = "https://api.open-meteo.com/v1/forecast"

def fetch_weather(latitude:float, longitude:float)->dict:
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": [
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation",
            "wind_speed_10m",
        ],
        "timezone": "Europe/Warsaw",
    }
    response = requests.get(
        API_URL,
        params=params
    )
    response.raise_for_status()
    return response.json()

if __name__ == "__main__":
    weather = fetch_weather(52.2297, 21.0122)
    print(weather)
