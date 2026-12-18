"""aaiclick's orchestration test fixtures (SQLite + embedded chdb), so the job
runs in-process via ``ajob_test`` with no PostgreSQL or ClickHouse server."""

import pytest

from aaiclick.testing import (  # noqa: F401 - re-exported as pytest fixtures
    gc_leak_check,
    orch_ctx,
    orch_module_ctx,
    worker_databases,
)


@pytest.fixture(scope="session", autouse=True)
def _worker_databases():
    with worker_databases():
        yield
