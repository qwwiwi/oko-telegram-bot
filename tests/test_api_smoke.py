import os
import subprocess
import sys
from pathlib import Path

SMOKE = Path(__file__).parent.parent / "scripts" / "api_smoke.py"


def test_smoke_passes_when_scratch_root_is_behind_a_symlink(db, tmp_path):
    # macOS TMPDIR lives under /var -> /private/var, while the product refuses
    # storage roots with symlinks in them, so the smoke has to resolve its root.
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)
    result = subprocess.run(
        [sys.executable, str(SMOKE)],
        env={**os.environ, "ARCHIVE_DISPOSABLE_TEST_ROOT": str(link)},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    assert "PASS: localhost API" in result.stdout
