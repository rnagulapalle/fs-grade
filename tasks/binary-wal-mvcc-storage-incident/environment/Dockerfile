FROM python:3.12-slim

RUN pip install --no-cache-dir "pytest>=8,<9"

RUN useradd -m -s /bin/bash app && mkdir -p /app/kvwal /app/tests
COPY packages/fs-grade/tasks/binary-wal-mvcc-storage-incident/instruction.md /app/instruction.md
COPY packages/fs-grade/tasks/binary-wal-mvcc-storage-incident/environment/kvwal /app/kvwal
COPY packages/fs-grade/tasks/binary-wal-mvcc-storage-incident/environment/tests/test_smoke.py /app/tests/test_smoke.py
COPY packages/fs-grade/tasks/binary-wal-mvcc-storage-incident/environment/check_visible.py /app/check_visible.py

RUN chmod +x /app/check_visible.py && chown -R app:app /app

USER app
WORKDIR /app
