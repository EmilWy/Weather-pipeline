
FROM python:3.11-slim

WORKDIR /app

# Narzędzia systemowe – opcjonalne, zależnie od bibliotek
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Zależności Pythona
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir pytest

# Ścieżka do kodu aplikacji
ENV PYTHONPATH=/app/src

# Domyślne uruchomienie testów
CMD ["pytest", "-v", "/app/tests"]
