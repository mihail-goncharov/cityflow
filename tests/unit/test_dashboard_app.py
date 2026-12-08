from pathlib import Path

from streamlit.testing.v1 import AppTest

from dashboard.config import Settings

# AppTest resolves a relative path from this file's folder, so use an absolute one.
APP = Path(__file__).resolve().parents[2] / "dashboard" / "app.py"


def run_app(monkeypatch, duckdb_path: Path) -> AppTest:
    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(duckdb_path))
    app = AppTest.from_file(str(APP)).run()
    assert not app.exception
    assert app.title[0].value == Settings.title
    return app


def test_app_without_gold_data_says_so(monkeypatch, tmp_path):
    app = run_app(monkeypatch, tmp_path / "missing.duckdb")

    assert "No Gold data yet" in app.info[0].value


def test_app_with_gold_data_finds_it(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    gold.touch()

    app = run_app(monkeypatch, gold)

    assert not app.info
    assert "Gold database found" in app.success[0].value
