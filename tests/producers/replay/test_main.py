import logging
from pathlib import Path

import pytest

from fadewatch.producers.replay.__main__ import main


def test_an_expected_error_is_one_line_and_exit_code_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("REPLAY_INCIDENTS_DIR", str(tmp_path))

    with caplog.at_level(logging.ERROR):
        assert main(argv=["--incident", "no-such-incident"]) == 1

    assert "no-such-incident" in caplog.text
    assert "Traceback" not in caplog.text
