FROM python:3.11-slim

WORKDIR /app

# Kopiujemy zależności
COPY requirements.txt .
COPY pyproject.toml .

# Instalujemy zależności
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# Kopiujemy kod aplikacji
COPY app/src/ ./app/src/

# Instalujemy aplikację jako pakiet Python
RUN pip install --no-cache-dir -e .

CMD ["python", "--version"]
