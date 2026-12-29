FROM python:3.12-slim

WORKDIR /app

# Install dependencies first for better layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy project source and dbt models
COPY src/ ./src/
COPY dbt_sales/ ./dbt_sales/
COPY pyproject.toml .

# Default: generate fresh initial + 1 daily incremental batch and run full Medallion ELT
CMD ["python", "-m", "src.pipeline", "--generate-initial", "--start-date", "2026-12-29"]
