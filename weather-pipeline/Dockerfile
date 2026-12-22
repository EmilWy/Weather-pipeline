FROM eclipse-temurin:17-jdk

WORKDIR /app

# Python and pip
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    python3-venv \
    && rm -rf /var/lib/apt/lists/*

# Virtual environment
RUN python3 -m venv /opt/venv

ENV PATH="/opt/venv/bin:${PATH}"
ENV PYTHONPATH=/app/app/src

# Project configuration
COPY pyproject.toml .

# Install project and development dependencies
COPY app/ ./app/

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -e ".[dev,dbt,notebook]"

# Configuration files
COPY files_config/ ./files_config/

CMD ["python", "-m", "pytest", "app/tests", "-v"]
