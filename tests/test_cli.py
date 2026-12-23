import sys

from bcb_pipeline import __main__, client

VALUES = {432: "15", 433: "0.4", 1: "5.5"}


def test_command_line_run(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(client, "fetch", lambda code, start, end: [("2026-01-02", VALUES[code])])
    monkeypatch.setattr(sys, "argv", ["bcb_pipeline", "--db", str(tmp_path / "db" / "t.duckdb")])
    __main__.main()
    last_line = capsys.readouterr().out.splitlines()[-1].split()
    assert last_line == ["2026-01-01", "15.00", "0.40", "-", "5.50", "-"]
