FROM eclipse-temurin:17-jdk

WORKDIR /app

# Instalacja Pythona i pip
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    python3-venv \
    && rm -rf /var/lib/apt/lists/*

# Zależności projektu
COPY requirements.txt .
COPY pyproject.toml .

RUN python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/venv/bin/pip install --no-cache-dir -r requirements.txt

ENV PATH="/opt/venv/bin:${PATH}"
ENV PYTHONPATH=/app/app/src

# Kod aplikacji i testy
COPY app/ ./app/
COPY files_config/ ./files_config/

# Instalacja projektu
RUN pip install --no-cache-dir -e .

CMD ["python", "-m", "pytest", "app/tests", "-v"]
