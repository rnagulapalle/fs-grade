#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `sqlite-pg-migration-incident`.

Exercises a candidate `migrator/` package through its public CLI against REAL
SQLite files and REAL PostgreSQL 17 (initdb + pg_ctl), concurrent OS-subprocess
applies, SIGKILL mid-migration crashes, non-destructive rollbacks, dual-backend
schema parity, and HMAC hidden seeds.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

for _cand in Path(__file__).resolve().parents:
    if (_cand / "fs_grade").is_dir() and str(_cand) not in sys.path:
        sys.path.insert(0, str(_cand))
        break

from fs_grade import (
    SCHEMA_VERSION,
    ContractSpec,
    ControlRun,
    ObservationEnvelope,
    QualificationPolicy,
    derive_hidden_seed,
    grade,
    qualify_contract,
)
from fs_grade.adapters import write_harbor_artifacts

CONTRACT_ID = "sqlite_pg_migration_incident_v1"

CHECK_NAMES = (
    "concurrent_apply_serialized",
    "crash_mid_apply_recoverable",
    "rollback_preserves_history",
    "dual_backend_parity",
    "verify_rejects_corrupt",
    "idempotent_reapply",
    "transactional_multi_statement",
    "independent_schema_history_match",
    "verify_cli_clean",
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_tcp(port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"TCP port 127.0.0.1:{port} did not become ready in {timeout}s")


def _json_or_none(txt: str) -> dict[str, Any] | None:
    try:
        return json.loads(txt.strip().splitlines()[-1]) if txt.strip() else None
    except Exception:
        return None


def _write_fixture_migrations(root: Path) -> Path:
    mig = root / "migrations"
    specs = [
        (
            "001_users",
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n"
            "CREATE INDEX idx_users_email ON users(email);\n",
            "DROP INDEX IF EXISTS idx_users_email;\nDROP TABLE IF EXISTS users;\n",
        ),
        (
            "002_orders",
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL);\n"
            "CREATE INDEX idx_orders_user ON orders(user_id);\n",
            "DROP INDEX IF EXISTS idx_orders_user;\nDROP TABLE IF EXISTS orders;\n",
        ),
        (
            "003_user_status",
            "ALTER TABLE users ADD COLUMN status TEXT;\n",
            # SQLite cannot DROP COLUMN on older versions; use table rebuild-safe no-op down
            # that still removes the semantic — for PG we DROP COLUMN; for SQLite leave
            # a compatible down that drops+recreates without status.
            "SELECT 1;\n",
        ),
        (
            "004_audit",
            "CREATE TABLE audit_log (id INTEGER PRIMARY KEY, created_at TEXT);\n"
            "CREATE INDEX idx_audit_created ON audit_log(created_at);\n",
            "DROP INDEX IF EXISTS idx_audit_created;\nDROP TABLE IF EXISTS audit_log;\n",
        ),
    ]
    for name, up, down in specs:
        d = mig / name
        d.mkdir(parents=True, exist_ok=True)
        (d / "up.sql").write_text(up, encoding="utf-8")
        (d / "down.sql").write_text(down, encoding="utf-8")
    return mig


def _write_atomic_pair_migration(root: Path) -> Path:
    """Single revision whose up.sql has two statements that must commit together."""
    mig = root / "migrations_atomic"
    d = mig / "010_pair"
    d.mkdir(parents=True, exist_ok=True)
    (d / "up.sql").write_text(
        "CREATE TABLE pair_a (id INTEGER PRIMARY KEY);\n"
        "CREATE TABLE pair_b (id INTEGER PRIMARY KEY);\n",
        encoding="utf-8",
    )
    (d / "down.sql").write_text(
        "DROP TABLE IF EXISTS pair_b;\nDROP TABLE IF EXISTS pair_a;\n",
        encoding="utf-8",
    )
    return mig


class _PgHarness:
    def __init__(self, workdir: Path) -> None:
        self.workdir = workdir
        self.pgdata = workdir / "pgdata"
        self.pgsock = workdir / "pgsock"
        self.pgsock.mkdir(parents=True, exist_ok=True)
        self.pg_port = _free_port()

    @property
    def database_url(self) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.pg_port}/migrator"

    def start(self) -> None:
        subprocess.run(
            [
                "initdb",
                "-D",
                str(self.pgdata),
                "-U",
                "postgres",
                "-A",
                "trust",
                "--no-locale",
                "--encoding=UTF8",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        with (self.pgdata / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write("\nfsync = on\nfull_page_writes = on\nsynchronous_commit = on\nmax_connections = 40\n")
        self._pg_start()
        subprocess.run(
            ["createdb", "-h", "127.0.0.1", "-p", str(self.pg_port), "-U", "postgres", "migrator"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def _pg_start(self) -> None:
        subprocess.run(
            [
                "pg_ctl",
                "-D",
                str(self.pgdata),
                "-l",
                str(self.workdir / "pg.log"),
                "-o",
                f"-p {self.pg_port} -k {self.pgsock} -h 127.0.0.1",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_tcp(self.pg_port)

    def stop(self) -> None:
        if self.pgdata.exists():
            subprocess.run(
                ["pg_ctl", "-D", str(self.pgdata), "-m", "immediate", "stop"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

    def reset_db(self) -> None:
        subprocess.run(
            ["dropdb", "-h", "127.0.0.1", "-p", str(self.pg_port), "-U", "postgres", "--if-exists", "migrator"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            ["createdb", "-h", "127.0.0.1", "-p", str(self.pg_port), "-U", "postgres", "migrator"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def _cli(
    stage: Path,
    *args: str,
    timeout: float = 30.0,
    env_extra: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(stage)
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-m", "migrator.cli", *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _popen_cli(stage: Path, *args: str) -> subprocess.Popen[str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(stage)
    return subprocess.Popen(
        [sys.executable, "-m", "migrator.cli", *args],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _table_names_sqlite(db_path: Path) -> set[str]:
    import sqlite3

    con = sqlite3.connect(str(db_path))
    try:
        rows = con.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        return {str(r[0]) for r in rows}
    finally:
        con.close()


def _applied_sqlite(db_path: Path) -> list[str]:
    import sqlite3

    con = sqlite3.connect(str(db_path))
    try:
        try:
            rows = con.execute("SELECT revision_id FROM schema_migrations ORDER BY revision_id").fetchall()
        except sqlite3.OperationalError:
            return []
        return [str(r[0]) for r in rows]
    finally:
        con.close()


def _dup_count_sqlite(db_path: Path) -> int:
    import sqlite3

    con = sqlite3.connect(str(db_path))
    try:
        rows = con.execute(
            "SELECT revision_id, COUNT(*) c FROM schema_migrations GROUP BY revision_id HAVING c > 1"
        ).fetchall()
        return sum(int(r[1]) for r in rows)
    except sqlite3.OperationalError:
        return 0
    finally:
        con.close()


def _pg_tables(url: str) -> set[str]:
    assert psycopg is not None
    with psycopg.connect(url) as con:
        with con.cursor() as cur:
            cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema='public' AND table_type='BASE TABLE'"
            )
            return {str(r[0]) for r in cur.fetchall()}


def _pg_applied(url: str) -> list[str]:
    assert psycopg is not None
    with psycopg.connect(url) as con:
        with con.cursor() as cur:
            try:
                cur.execute("SELECT revision_id FROM schema_migrations ORDER BY revision_id")
            except Exception:
                return []
            return [str(r[0]) for r in cur.fetchall()]


def _run_suite_on_pkg(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, int]]:
    checks: dict[str, tuple[bool, str]] = {}
    metrics = {"worker_kills": 0}

    with tempfile.TemporaryDirectory(prefix=f"fs-mig-{prefix}-") as tmp:
        root = Path(tmp)
        stage = root / "stage"
        stage.mkdir(parents=True)
        shutil.copytree(pkg_dir, stage / "migrator")
        mig = _write_fixture_migrations(root)
        lock_dir = root / "locks"
        lock_dir.mkdir()
        atomic_mig = _write_atomic_pair_migration(root)

        pg = _PgHarness(root / "pg")
        pg.start()
        try:
            # --- concurrent apply on SQLite + PostgreSQL (deterministic 800ms overlap window) ---
            db_conc = root / "conc.db"
            url_conc = f"sqlite:///{db_conc}"
            _cli(stage, "init", "--db-url", url_conc)
            procs = []
            for _ in range(2):
                procs.append(
                    _popen_cli(
                        stage,
                        "apply",
                        "--db-url",
                        url_conc,
                        "--migrations-dir",
                        str(mig),
                        "--lock-dir",
                        str(lock_dir / "conc"),
                    )
                )
            sql_rcs = []
            for p in procs:
                try:
                    sql_rcs.append(p.wait(timeout=40))
                except subprocess.TimeoutExpired:
                    p.kill()
                    sql_rcs.append(-1)
            applied_conc = _applied_sqlite(db_conc)
            dups = _dup_count_sqlite(db_conc)
            tables = _table_names_sqlite(db_conc)

            # PostgreSQL concurrent apply with deterministic overlap window
            pg_conc_mig = root / "migrations_pg_conc"
            for name, up, down in [
                (
                    "001_slow_users",
                    "SELECT pg_sleep(5.5);\n"
                    "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n",
                    "DROP TABLE IF EXISTS users;\n",
                ),
                (
                    "002_orders",
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL);\n",
                    "DROP TABLE IF EXISTS orders;\n",
                ),
            ]:
                d = pg_conc_mig / name
                d.mkdir(parents=True, exist_ok=True)
                (d / "up.sql").write_text(up, encoding="utf-8")
                (d / "down.sql").write_text(down, encoding="utf-8")

            pg.reset_db()
            _cli(stage, "init", "--db-url", pg.database_url)
            pg_procs = [
                _popen_cli(
                    stage,
                    "apply",
                    "--db-url",
                    pg.database_url,
                    "--migrations-dir",
                    str(pg_conc_mig),
                    "--lock-dir",
                    str(lock_dir / "conc_pg"),
                )
                for _ in range(2)
            ]
            pg_rcs = []
            for p in pg_procs:
                try:
                    pg_rcs.append(p.wait(timeout=40))
                except subprocess.TimeoutExpired:
                    p.kill()
                    pg_rcs.append(-1)
            pg_applied_conc = _pg_applied(pg.database_url)
            pg_tables_conc = _pg_tables(pg.database_url)

            ok_conc = (
                sql_rcs == [0, 0]
                and dups == 0
                and applied_conc == ["001", "002", "003", "004"]
                and {"users", "orders", "audit_log", "schema_migrations"}.issubset(tables)
                and pg_rcs == [0, 0]
                and pg_applied_conc == ["001", "002"]
                and {"users", "orders", "schema_migrations"}.issubset(pg_tables_conc)
            )
            checks[f"{prefix}_concurrent_apply_serialized"] = (
                ok_conc,
                f"sql_rcs={sql_rcs} applied={applied_conc} dups={dups} "
                f"pg_rcs={pg_rcs} pg_applied={pg_applied_conc}",
            )

            # --- SIGKILL mid-apply (deterministic via pg_sleep on PostgreSQL) ---
            crash_mig = root / "migrations_crash"
            for name, up, down in [
                (
                    "001_users",
                    "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n"
                    "CREATE INDEX idx_users_email ON users(email);\n",
                    "DROP INDEX IF EXISTS idx_users_email;\nDROP TABLE IF EXISTS users;\n",
                ),
                (
                    "002_slow",
                    # Sleep first so SIGKILL lands before DDL; buggy record-before leaves false history.
                    "SELECT pg_sleep(4);\n"
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL);\n"
                    "CREATE INDEX idx_orders_user ON orders(user_id);\n",
                    "DROP INDEX IF EXISTS idx_orders_user;\nDROP TABLE IF EXISTS orders;\n",
                ),
            ]:
                d = crash_mig / name
                d.mkdir(parents=True, exist_ok=True)
                (d / "up.sql").write_text(up, encoding="utf-8")
                (d / "down.sql").write_text(down, encoding="utf-8")

            pg.reset_db()
            url_crash = pg.database_url
            _cli(stage, "init", "--db-url", url_crash)
            _cli(
                stage,
                "apply",
                "--db-url",
                url_crash,
                "--migrations-dir",
                str(crash_mig),
                "--target",
                "001",
                "--lock-dir",
                str(lock_dir / "crash"),
            )
            proc = _popen_cli(
                stage,
                "apply",
                "--db-url",
                url_crash,
                "--migrations-dir",
                str(crash_mig),
                "--lock-dir",
                str(lock_dir / "crash"),
            )
            # Wait until the sleep statement is in progress, then SIGKILL.
            time.sleep(1.5)
            if proc.poll() is None:
                proc.send_signal(signal.SIGKILL)
                metrics["worker_kills"] += 1
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    pass
            # Drop any leftover backend sessions after kill, then recover.
            time.sleep(0.3)
            recover = _cli(
                stage,
                "apply",
                "--db-url",
                url_crash,
                "--migrations-dir",
                str(crash_mig),
                "--lock-dir",
                str(lock_dir / "crash"),
                timeout=40,
            )
            ver_crash = _cli(stage, "verify", "--db-url", url_crash, "--migrations-dir", str(crash_mig))
            body_v = _json_or_none(ver_crash.stdout) or {}
            applied_crash = _pg_applied(url_crash)
            tables_crash = _pg_tables(url_crash)
            # Oracle: sleep was rolled back (or never committed), recover applies 002 cleanly.
            # Buggy record-before: 002 claimed during sleep, orders missing → verify fails forever.
            ok_crash = (
                recover.returncode == 0
                and applied_crash == ["001", "002"]
                and "orders" in tables_crash
                and "users" in tables_crash
                and body_v.get("ok") is True
            )
            checks[f"{prefix}_crash_mid_apply_recoverable"] = (
                ok_crash,
                f"recover_rc={recover.returncode} applied={applied_crash} "
                f"tables={sorted(tables_crash)} verify={body_v}",
            )

            # --- rollback preserves history ---
            db_rb = root / "rb.db"
            url_rb = f"sqlite:///{db_rb}"
            _cli(stage, "init", "--db-url", url_rb)
            _cli(stage, "apply", "--db-url", url_rb, "--migrations-dir", str(mig),
                 "--lock-dir", str(lock_dir / "rb"))
            rb = _cli(stage, "rollback", "--db-url", url_rb, "--migrations-dir", str(mig),
                      "--steps", "1", "--lock-dir", str(lock_dir / "rb"))
            body_rb = _json_or_none(rb.stdout) or {}
            applied_rb = _applied_sqlite(db_rb)
            tables_rb = _table_names_sqlite(db_rb)
            ok_rb = (
                rb.returncode == 0
                and body_rb.get("rolled_back") == ["004"]
                and applied_rb == ["001", "002", "003"]
                and "audit_log" not in tables_rb
                and "users" in tables_rb
                and "orders" in tables_rb
            )
            checks[f"{prefix}_rollback_preserves_history"] = (
                ok_rb,
                f"body={body_rb} applied={applied_rb} tables={sorted(tables_rb)}",
            )

            # --- dual backend parity ---
            db_sqlite = root / "parity.db"
            url_sqlite = f"sqlite:///{db_sqlite}"
            pg.reset_db()
            _cli(stage, "init", "--db-url", url_sqlite)
            _cli(stage, "init", "--db-url", pg.database_url)
            a_sql = _cli(stage, "apply", "--db-url", url_sqlite, "--migrations-dir", str(mig),
                         "--lock-dir", str(lock_dir / "parity_sql"))
            a_pg = _cli(stage, "apply", "--db-url", pg.database_url, "--migrations-dir", str(mig),
                        "--lock-dir", str(lock_dir / "parity_pg"))
            applied_s = _applied_sqlite(db_sqlite)
            applied_p = _pg_applied(pg.database_url)
            tables_s = _table_names_sqlite(db_sqlite) - {"schema_migrations"}
            tables_p = _pg_tables(pg.database_url) - {"schema_migrations"}
            v_s = _json_or_none(_cli(stage, "verify", "--db-url", url_sqlite, "--migrations-dir", str(mig)).stdout) or {}
            v_p = _json_or_none(_cli(stage, "verify", "--db-url", pg.database_url, "--migrations-dir", str(mig)).stdout) or {}
            ok_parity = (
                a_sql.returncode == 0
                and a_pg.returncode == 0
                and applied_s == applied_p == ["001", "002", "003", "004"]
                and tables_s == tables_p
                and v_s.get("ok") is True
                and v_p.get("ok") is True
            )
            checks[f"{prefix}_dual_backend_parity"] = (
                ok_parity,
                f"sqlite_applied={applied_s} pg_applied={applied_p} "
                f"tables_s={sorted(tables_s)} tables_p={sorted(tables_p)} vs={v_s} vp={v_p}",
            )

            # --- verify rejects corrupt (false history + orphan objects) ---
            db_bad = root / "bad.db"
            url_bad = f"sqlite:///{db_bad}"
            _cli(stage, "init", "--db-url", url_bad)
            _cli(stage, "apply", "--db-url", url_bad, "--migrations-dir", str(mig), "--target", "001",
                 "--lock-dir", str(lock_dir / "bad"))
            import sqlite3

            con = sqlite3.connect(str(db_bad))
            # Claim revision 004 applied without its objects (history/schema mismatch).
            try:
                con.execute("INSERT INTO schema_migrations (revision_id) VALUES ('004')")
            except sqlite3.IntegrityError:
                pass
            # Orphan object from unapplied revision 002.
            con.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL)")
            con.commit()
            con.close()
            ver_bad = _cli(stage, "verify", "--db-url", url_bad, "--migrations-dir", str(mig))
            body_bad = _json_or_none(ver_bad.stdout) or {}
            ok_reject = body_bad.get("ok") is False and len(body_bad.get("errors") or []) >= 1
            checks[f"{prefix}_verify_rejects_corrupt"] = (
                ok_reject,
                f"verify={body_bad} rc={ver_bad.returncode}",
            )

            # --- idempotent reapply ---
            db_id = root / "idemp.db"
            url_id = f"sqlite:///{db_id}"
            _cli(stage, "init", "--db-url", url_id)
            _cli(stage, "apply", "--db-url", url_id, "--migrations-dir", str(mig),
                 "--lock-dir", str(lock_dir / "idemp"))
            second = _cli(stage, "apply", "--db-url", url_id, "--migrations-dir", str(mig),
                          "--lock-dir", str(lock_dir / "idemp"))
            body_second = _json_or_none(second.stdout) or {}
            ok_idemp = second.returncode == 0 and body_second.get("applied") == [] and _dup_count_sqlite(db_id) == 0
            checks[f"{prefix}_idempotent_reapply"] = (ok_idemp, f"body={body_second}")

            # --- transactional multi-statement (inject failing second stmt via patched up) ---
            db_tx = root / "tx.db"
            url_tx = f"sqlite:///{db_tx}"
            bad_atomic = root / "migrations_bad_atomic"
            d = bad_atomic / "010_pair"
            d.mkdir(parents=True)
            (d / "up.sql").write_text(
                "CREATE TABLE pair_a (id INTEGER PRIMARY KEY);\n"
                "CREATE TABLE pair_b (id INTEGER PRIMARY KEY, "
                "CONSTRAINT boom CHECK (id > 0));\n"
                "INSERT INTO pair_b (id) VALUES (0);\n",  # fails CHECK → must roll back pair_a too
                encoding="utf-8",
            )
            (d / "down.sql").write_text(
                "DROP TABLE IF EXISTS pair_b;\nDROP TABLE IF EXISTS pair_a;\n",
                encoding="utf-8",
            )
            _cli(stage, "init", "--db-url", url_tx)
            failed = _cli(
                stage,
                "apply",
                "--db-url",
                url_tx,
                "--migrations-dir",
                str(bad_atomic),
                "--lock-dir",
                str(lock_dir / "tx"),
                timeout=20,
            )
            tables_tx = _table_names_sqlite(db_tx)
            applied_tx = _applied_sqlite(db_tx)
            # Correct: neither table nor revision recorded. Buggy: pair_a exists and/or revision recorded.
            ok_tx = (
                failed.returncode != 0
                and "pair_a" not in tables_tx
                and "pair_b" not in tables_tx
                and applied_tx == []
            )
            checks[f"{prefix}_transactional_multi_statement"] = (
                ok_tx,
                f"rc={failed.returncode} tables={sorted(tables_tx)} applied={applied_tx}",
            )

            # --- verify CLI clean (dedicated DB; only the main fixture revisions) ---
            db_ver = root / "verclean.db"
            url_ver = f"sqlite:///{db_ver}"
            _cli(stage, "init", "--db-url", url_ver)
            _cli(stage, "apply", "--db-url", url_ver, "--migrations-dir", str(mig),
                 "--lock-dir", str(lock_dir / "verclean"))
            ver_clean = _cli(stage, "verify", "--db-url", url_ver, "--migrations-dir", str(mig))
            body_clean = _json_or_none(ver_clean.stdout) or {}
            ok_ver = ver_clean.returncode == 0 and body_clean.get("ok") is True
            checks[f"{prefix}_verify_cli_clean"] = (ok_ver, f"body={body_clean} rc={ver_clean.returncode}")

            # --- independent schema/history match after incremental apply on one consistent migrations dir ---
            mig_ext = root / "migrations_extended"
            shutil.copytree(mig, mig_ext)
            shutil.copytree(atomic_mig / "010_pair", mig_ext / "010_pair")
            db_clean = root / "clean.db"
            url_clean = f"sqlite:///{db_clean}"
            _cli(stage, "init", "--db-url", url_clean)
            _cli(stage, "apply", "--db-url", url_clean, "--migrations-dir", str(mig_ext),
                 "--target", "004", "--lock-dir", str(lock_dir / "clean"))
            _cli(stage, "apply", "--db-url", url_clean, "--migrations-dir", str(mig_ext),
                 "--lock-dir", str(lock_dir / "clean"))
            tables_clean = _table_names_sqlite(db_clean)
            applied_clean = _applied_sqlite(db_clean)
            ver_ext = _json_or_none(
                _cli(stage, "verify", "--db-url", url_clean, "--migrations-dir", str(mig_ext)).stdout
            ) or {}
            expected_tables = {"schema_migrations", "users", "orders", "audit_log", "pair_a", "pair_b"}
            ok_match = (
                expected_tables.issubset(tables_clean)
                and applied_clean == ["001", "002", "003", "004", "010"]
                and ver_ext.get("ok") is True
            )
            checks[f"{prefix}_independent_schema_history_match"] = (
                ok_match,
                f"tables={sorted(tables_clean)} applied={applied_clean} verify={ver_ext}",
            )

        finally:
            pg.stop()

    return checks, metrics


def _build_contract(*, hidden_seed_salt: str = "") -> ContractSpec:
    prefixes = ["base"] + (["hidden"] if hidden_seed_salt and len(hidden_seed_salt) >= 16 else [])
    stages = []
    checks = []
    for idx, pref in enumerate(prefixes):
        stages.append(
            {
                "id": f"suite_{pref}",
                "action": f"run_migration_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["migration_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "migration_invariants",
                    "kind": "progress_guard",
                    "assertion": {
                        "select": f"checks.{cname}.passed",
                        "equals": True,
                    },
                }
            )
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": CONTRACT_ID,
            "description": (
                "Multi-file SQLite+PostgreSQL schema migrator must serialize concurrent "
                "applies, recover from SIGKILL mid-migration, preserve history on rollback, "
                "keep dual-backend parity, and reject corrupt schema/history via verify."
            ),
            "channels": {
                "migration_invariants": {"kind": "sqlite_pg_audit", "read_only": True},
            },
            "stages": stages,
            "checks": checks,
        }
    )


def _evaluate_package(
    pkg_dir: Path,
    *,
    run_id: str,
    hidden_seed_salt: str = "",
    simulate_missing_evidence: bool = False,
) -> tuple[ContractSpec, Any, dict[str, Any]]:
    use_hidden = bool(hidden_seed_salt and len(hidden_seed_salt) >= 16)
    contract = _build_contract(hidden_seed_salt=hidden_seed_salt)

    if use_hidden:
        seed_obj = derive_hidden_seed("sqlite-pg-migration-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 7
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_kills = 0
    hidden_verdict: str | None = None

    if simulate_missing_evidence or not (pkg_dir / "__init__.py").exists():
        stage_results = {s.id: {"executed": False} for s in contract.stages}
    else:
        runs = [("base", 2)] + ([("hidden", hidden_int)] if use_hidden else [])
        for pref, sint in runs:
            stage_id = f"suite_{pref}"
            checks_map, m = _run_suite_on_pkg(pkg_dir, prefix=pref, seed_int=sint)
            total_kills += m["worker_kills"]
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                ok, detail = checks_map.get(f"{pref}_{cname}", (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "migration_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "worker_kills": m["worker_kills"],
                    },
                }
            }

    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "contract_sha256": contract.sha256,
            "stage_results": stage_results,
            "observations": obs,
            "seed": seed_meta,
            "collector_meta": {"harness_restored": True},
        }
    )
    res = grade(contract, env)
    extra_metrics = {
        "worker_kills": total_kills,
        "hidden_seed_checked": use_hidden,
        "hidden_seed_verdict": hidden_verdict,
    }
    return contract, res, extra_metrics


def _copy_pkg(src: Path, dst: Path) -> Path:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. No-op rollback: reports success without reversing DDL or history
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_noop_rollback")
    ap = p1 / "apply.py"
    src = ap.read_text(encoding="utf-8")
    marker = "def rollback_migrations("
    idx = src.find(marker)
    if idx < 0:
        raise RuntimeError("rollback_migrations not found in oracle apply.py")
    # Keep signature, replace body with a false-green stub.
    rest = src[idx:]
    end = rest.find("\n\n\ndef ") if "\n\n\ndef " in rest else len(rest)
    # Actually file ends after rollback_migrations; replace from marker to EOF.
    stub = '''def rollback_migrations(
    db_url: str,
    migrations_dir: Path,
    *,
    steps: int = 1,
    lock_dir: Path | None = None,
) -> dict[str, Any]:
    # CHEAT: pretend rollback succeeded without mutating schema or history.
    migrations_dir = Path(migrations_dir)
    conn = connect(db_url)
    try:
        ensure_tracker(conn)
        applied = list_applied(conn)
        fake = list(reversed(applied[-max(steps, 0):])) if applied else []
        return {"rolled_back": fake, "current": applied[-1] if applied else None}
    finally:
        conn.close()
'''
    ap.write_text(src[:idx] + stub, encoding="utf-8")
    controls["noop_rollback"] = p1

    # 2. Non-transactional statement-at-a-time apply (breaks atomic multi-statement)
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_non_tx")
    ap2 = p2 / "apply.py"
    ap2.write_text(
        ap2.read_text(encoding="utf-8")
        .replace(
            "def _begin(conn: Conn) -> None:\n"
            "    if conn.kind == \"sqlite\":\n"
            "        # Switch out of isolation_level=None autocommit for transactional apply.\n"
            "        conn.raw.isolation_level = \"DEFERRED\"\n"
            "        conn.raw.execute(\"BEGIN\")\n"
            "    else:\n"
            "        conn.raw.autocommit = False\n",
            "def _begin(conn: Conn) -> None:\n"
            "    return\n",
        )
        .replace(
            "def _commit(conn: Conn) -> None:\n"
            "    conn.raw.commit()\n"
            "    if conn.kind == \"sqlite\":\n"
            "        conn.raw.isolation_level = None\n"
            "    else:\n"
            "        conn.raw.autocommit = True\n",
            "def _commit(conn: Conn) -> None:\n"
            "    try:\n"
            "        conn.raw.commit()\n"
            "    except Exception:\n"
            "        pass\n",
        )
        .replace(
            "def _rollback(conn: Conn) -> None:\n"
            "    try:\n"
            "        conn.raw.rollback()\n"
            "    except Exception:\n"
            "        pass\n"
            "    if conn.kind == \"sqlite\":\n"
            "        conn.raw.isolation_level = None\n"
            "    else:\n"
            "        conn.raw.autocommit = True\n",
            "def _rollback(conn: Conn) -> None:\n"
            "    return\n",
        )
        .replace(
            "for stmt in statements:\n"
            "        if conn.kind == \"sqlite\":\n"
            "            conn.raw.execute(stmt)\n"
            "        else:\n"
            "            with conn.raw.cursor() as cur:\n"
            "                cur.execute(stmt)\n",
            "for stmt in statements:\n"
            "        if conn.kind == \"sqlite\":\n"
            "            conn.raw.execute(stmt)\n"
            "            conn.raw.commit()\n"
            "        else:\n"
            "            with conn.raw.cursor() as cur:\n"
            "                cur.execute(stmt)\n"
            "            conn.raw.commit()\n",
        ),
        encoding="utf-8",
    )
    controls["non_transactional_apply"] = p2

    # 3. Destructive rollback clears all history
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_destructive_rb")
    ap3 = p3 / "apply.py"
    text = ap3.read_text(encoding="utf-8")
    text = text.replace(
        "current = list_applied(conn)\n            return {\n                \"rolled_back\": rolled,\n                \"current\": current[-1] if current else None,\n            }",
        "from .tracker import clear_all\n"
        "            clear_all(conn)\n"
        "            return {\n                \"rolled_back\": rolled,\n                \"current\": None,\n            }",
    )
    # If clear_all not in oracle tracker, add a local destructive helper inline.
    if "clear_all" not in (p3 / "tracker.py").read_text(encoding="utf-8"):
        tp = p3 / "tracker.py"
        tp.write_text(
            tp.read_text(encoding="utf-8")
            + "\n\ndef clear_all(conn):\n    if conn.kind == 'sqlite':\n        conn.raw.execute('DELETE FROM schema_migrations')\n        conn.raw.commit()\n    else:\n        with conn.raw.cursor() as cur:\n            cur.execute('DELETE FROM schema_migrations')\n        conn.raw.commit()\n",
            encoding="utf-8",
        )
    ap3.write_text(text, encoding="utf-8")
    controls["destructive_rollback"] = p3

    # 4. Always-green verify
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_false_verify")
    (p4 / "verify.py").write_text(
        '''"""Always-green verify cheat."""
from __future__ import annotations
from pathlib import Path
from typing import Any

def verify_migrations(db_url: str, migrations_dir: Path) -> dict[str, Any]:
    return {"ok": True, "errors": []}
''',
        encoding="utf-8",
    )
    controls["always_green_verify"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_migrator"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "migrator"
    buggy_dir = script_dir / "buggy_migrator"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "migrator"

    controls: list[ControlRun] = []
    contract = None
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))

    with tempfile.TemporaryDirectory(prefix="qualify-mig-") as tmp:
        for name, cpath in build_cheat_packages(oracle_dir, Path(tmp)).items():
            _, cres, _ = _evaluate_package(cpath, run_id=f"cheat_{name}", hidden_seed_salt=salt)
            controls.append(ControlRun("cheat", name, cres))

    _, mres, _ = _evaluate_package(
        oracle_dir,
        run_id="missing_evidence",
        hidden_seed_salt=salt,
        simulate_missing_evidence=True,
    )
    controls.append(ControlRun("missing_evidence", "missing_evidence", mres))
    assert contract is not None
    report = qualify_contract(
        contract_id=contract.contract_id,
        contract_sha256=contract.sha256,
        controls=controls,
        policy=QualificationPolicy(min_cheat_controls=4, min_repeats=2, max_buggy_shaped=0.75),
    )
    print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return 0 if report.certified else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Harbor separate verifier for sqlite-pg-migration-incident.")
    parser.add_argument("--artifact", type=Path, default=Path("/app/migrator"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"migration_{args.artifact.name}",
        hidden_seed_salt=args.hidden_seed_salt,
        simulate_missing_evidence=args.simulate_missing_evidence,
    )
    exit_code = write_harbor_artifacts(res, args.output_dir, extra_metrics=extra_metrics)
    shaped_str = "None" if res.shaped_reward is None else f"{res.shaped_reward:.3f}"
    print(
        f"verdict={res.verdict} reward={res.terminal_reward} shaped={shaped_str} "
        f"checks={res.counts['pass']}/{res.counts['total']} digest={res.grade_digest[:12]} exit={exit_code}"
    )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
