FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "pytest>=8,<9"

RUN useradd -m -s /bin/bash app && mkdir -p /app/release_train /app/tests

COPY tasks/git-release-train-incident/instruction.md /app/instruction.md
COPY tasks/git-release-train-incident/environment/release_train /app/release_train
COPY tasks/git-release-train-incident/environment/tests/test_smoke.py /app/tests/test_smoke.py
COPY tasks/git-release-train-incident/environment/check_visible.py /app/check_visible.py

RUN chmod +x /app/check_visible.py && chown -R app:app /app

USER app
WORKDIR /app
