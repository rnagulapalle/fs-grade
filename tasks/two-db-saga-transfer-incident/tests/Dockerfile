FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        postgresql postgresql-client libpq-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4"

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier
COPY packages/fs-grade/fs_grade /verifier/fs_grade
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/solution/checkout_saga /verifier/oracle_checkout_saga
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/environment/checkout_saga /verifier/buggy_checkout_saga
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/tests/grade_two_db_saga.py /verifier/grade_two_db_saga.py
COPY packages/fs-grade/tasks/two-db-saga-transfer-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_two_db_saga.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PATH="/usr/lib/postgresql/17/bin:/usr/lib/postgresql/15/bin:${PATH}"
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
