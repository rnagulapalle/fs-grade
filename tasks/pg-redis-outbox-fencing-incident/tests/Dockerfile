FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        postgresql postgresql-client libpq-dev redis-server ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "redis>=5,<6"

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier
COPY packages/fs-grade/fs_grade /verifier/fs_grade
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/solution/outbox_dispatcher /verifier/oracle_outbox_dispatcher
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/environment/outbox_dispatcher /verifier/buggy_outbox_dispatcher
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/tests/grade_outbox_fencing.py /verifier/grade_outbox_fencing.py
COPY packages/fs-grade/tasks/pg-redis-outbox-fencing-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_outbox_fencing.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PATH="/usr/lib/postgresql/17/bin:/usr/lib/postgresql/15/bin:${PATH}"
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
