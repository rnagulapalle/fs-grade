FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        postgresql postgresql-client libpq-dev redis-server ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "redis>=5,<6"

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier

COPY fs_grade /verifier/fs_grade
COPY tasks/pg-redis-settlement-incident/solution/settlement_svc /verifier/oracle_settlement_svc
COPY tasks/pg-redis-settlement-incident/environment/settlement_svc /verifier/buggy_settlement_svc
COPY tasks/pg-redis-settlement-incident/tests/grade_settlement_incident.py /verifier/grade_settlement_incident.py
COPY tasks/pg-redis-settlement-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_settlement_incident.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PATH="/usr/lib/postgresql/17/bin:/usr/lib/postgresql/15/bin:${PATH}"
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
