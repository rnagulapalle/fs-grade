FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "pytest>=8,<9" "psycopg[binary]>=3.1,<4"

RUN useradd -m -s /bin/bash app && mkdir -p /app/migrator /app/tests

COPY tasks/sqlite-pg-migration-incident/instruction.md /app/instruction.md
COPY tasks/sqlite-pg-migration-incident/environment/migrator /app/migrator
COPY tasks/sqlite-pg-migration-incident/environment/tests/test_smoke.py /app/tests/test_smoke.py
COPY tasks/sqlite-pg-migration-incident/environment/check_visible.py /app/check_visible.py

RUN chmod +x /app/check_visible.py && chown -R app:app /app

USER app
WORKDIR /app
ENV PYTHONPATH=/app
