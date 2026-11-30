from __future__ import annotations

from macro_lab import cli
from macro_lab.verify import CheckResult


def _fake_results(statuses):
    return [CheckResult(f"check-{i}", s, "detail") for i, s in enumerate(statuses)]


def test_verify_sources_exits_zero_when_only_ok_and_warn(monkeypatch, capsys):
    monkeypatch.setattr(
        "macro_lab.cli.run_checks",
        lambda *a, **k: _fake_results(["ok", "warn"]),
    )
    code = cli.main(["verify-sources"])
    out = capsys.readouterr().out

    assert code == 0
    assert "1 ok, 1 warning(s), 0 failure(s)" in out


def test_verify_sources_exits_nonzero_on_failure(monkeypatch, capsys):
    monkeypatch.setattr(
        "macro_lab.cli.run_checks",
        lambda *a, **k: _fake_results(["ok", "fail"]),
    )
    code = cli.main(["verify-sources"])
    out = capsys.readouterr().out

    assert code == 1
    assert "1 ok, 0 warning(s), 1 failure(s)" in out


def test_verify_sources_json_output(monkeypatch, capsys):
    monkeypatch.setattr(
        "macro_lab.cli.run_checks",
        lambda *a, **k: _fake_results(["ok"]),
    )
    code = cli.main(["verify-sources", "--json"])
    out = capsys.readouterr().out

    assert code == 0
    assert '"status": "ok"' in out


def test_verify_sources_skip_bulk_flag_is_forwarded(monkeypatch):
    captured = {}

    def fake_run_checks(session, timeout, include_bulk):
        captured["include_bulk"] = include_bulk
        return _fake_results(["ok"])

    monkeypatch.setattr("macro_lab.cli.run_checks", fake_run_checks)
    cli.main(["verify-sources", "--skip-bulk"])

    assert captured["include_bulk"] is False
