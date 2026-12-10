FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        postgresql postgresql-client ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4"

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier

COPY fs_grade /verifier/fs_grade
COPY tasks/sqlite-pg-migration-incident/solution/migrator /verifier/oracle_migrator
COPY tasks/sqlite-pg-migration-incident/environment/migrator /verifier/buggy_migrator
COPY tasks/sqlite-pg-migration-incident/tests/grade_migration_incident.py /verifier/grade_migration_incident.py
COPY tasks/sqlite-pg-migration-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_migration_incident.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PATH="/usr/lib/postgresql/17/bin:/usr/lib/postgresql/15/bin:${PATH}"
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
