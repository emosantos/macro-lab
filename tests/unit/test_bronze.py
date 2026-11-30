from __future__ import annotations

from datetime import date

from macro_lab import bronze
from macro_lab.bronze import archive_raw, payload_hash


def test_payload_hash_is_stable():
    assert payload_hash(b"abc") == payload_hash(b"abc")
    assert payload_hash(b"abc") != payload_hash(b"abd")


def test_archive_raw_is_content_addressed_and_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr(bronze, "BRONZE_DIR", tmp_path)

    first = archive_raw("bcb_sgs", b'{"a": 1}', date(2026, 11, 23))
    second = archive_raw("bcb_sgs", b'{"a": 1}', date(2026, 11, 23))
    other = archive_raw("bcb_sgs", b'{"a": 2}', date(2026, 11, 23))

    assert first == second
    assert first.read_bytes() == b'{"a": 1}'
    assert other != first
    assert first.parent == tmp_path / "_raw" / "bcb_sgs" / "2026-11-23"


def test_archive_raw_separates_dates(tmp_path, monkeypatch):
    monkeypatch.setattr(bronze, "BRONZE_DIR", tmp_path)
    a = archive_raw("bcb_sgs", b"x", date(2026, 11, 22))
    b = archive_raw("bcb_sgs", b"x", date(2026, 11, 23))
    assert a != b
