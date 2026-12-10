FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN useradd -m -s /bin/bash verifier && mkdir -p /verifier /artifacts /logs/verifier

COPY fs_grade /verifier/fs_grade
COPY tasks/git-release-train-incident/solution/release_train /verifier/oracle_release_train
COPY tasks/git-release-train-incident/environment/release_train /verifier/buggy_release_train
COPY tasks/git-release-train-incident/tests/grade_release_train.py /verifier/grade_release_train.py
COPY tasks/git-release-train-incident/tests/test.sh /verifier/test.sh

RUN chmod +x /verifier/grade_release_train.py /verifier/test.sh \
    && chown -R verifier:verifier /verifier /logs/verifier \
    && ln -s /verifier /tests

USER verifier
WORKDIR /verifier
ENV PYTHON_BIN="python3"
CMD ["/verifier/test.sh"]
