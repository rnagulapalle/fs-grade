FROM python:3.12-slim

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier
COPY fs_grade /verifier/fs_grade
COPY tasks/binary-wal-mvcc-storage-incident/solution/kvwal /verifier/oracle_kvwal
COPY tasks/binary-wal-mvcc-storage-incident/environment/kvwal /verifier/buggy_kvwal
COPY tasks/binary-wal-mvcc-storage-incident/tests/grade_binary_wal_mvcc.py /verifier/grade_binary_wal_mvcc.py
COPY tasks/binary-wal-mvcc-storage-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_binary_wal_mvcc.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
