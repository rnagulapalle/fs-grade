FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        postgresql postgresql-client libpq-dev redis-server ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "redis>=5,<6" "pytest>=8,<9"

RUN useradd -m -s /bin/bash app && mkdir -p /app/outbox_dispatcher /app/tests
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/instruction.md /app/instruction.md
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/environment/outbox_dispatcher /app/outbox_dispatcher
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/environment/tests/test_smoke.py /app/tests/test_smoke.py
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/environment/check_visible.py /app/check_visible.py

RUN chmod +x /app/check_visible.py && chown -R app:app /app

USER app
WORKDIR /app
ENV PATH="/usr/lib/postgresql/17/bin:/usr/lib/postgresql/15/bin:${PATH}"
