FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        postgresql postgresql-client libpq-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "pytest>=8,<9"

RUN useradd -m -s /bin/bash app && mkdir -p /app/checkout_saga /app/tests
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/instruction.md /app/instruction.md
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/environment/checkout_saga /app/checkout_saga
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/environment/tests/test_smoke.py /app/tests/test_smoke.py
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/environment/check_visible.py /app/check_visible.py

RUN chmod +x /app/check_visible.py && chown -R app:app /app

USER app
WORKDIR /app
ENV PATH="/usr/lib/postgresql/17/bin:/usr/lib/postgresql/15/bin:${PATH}"
