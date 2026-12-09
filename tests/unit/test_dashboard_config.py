from cityflow.dashboard.config import DEFAULT_DUCKDB_PATH, load_settings


def test_duckdb_path_defaults_to_the_dbt_project(monkeypatch):
    monkeypatch.delenv("CITYFLOW_DUCKDB_PATH", raising=False)

    assert load_settings().duckdb_path == DEFAULT_DUCKDB_PATH


def test_duckdb_path_comes_from_the_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(tmp_path / "gold.duckdb"))

    assert load_settings().duckdb_path == tmp_path / "gold.duckdb"
