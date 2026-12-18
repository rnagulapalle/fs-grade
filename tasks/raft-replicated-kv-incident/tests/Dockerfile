FROM python:3.12-slim

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier
COPY fs_grade /verifier/fs_grade
COPY tasks/raft-replicated-kv-incident/solution/raftkv /verifier/oracle_raftkv
COPY tasks/raft-replicated-kv-incident/environment/raftkv /verifier/buggy_raftkv
COPY tasks/raft-replicated-kv-incident/tests/grade_raft_cluster.py /verifier/grade_raft_cluster.py
COPY tasks/raft-replicated-kv-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_raft_cluster.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
