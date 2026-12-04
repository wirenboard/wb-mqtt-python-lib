"""
What the import of the library changes in the process.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

import wb_mqtt_lib

# Turns DNS-over-HTTPS on as if httpx were installed, then imports the library
_DOH_CHECK = """
from dns import _features
_features.force("doh", True)
import wb_mqtt_lib
assert _features.have("doh") is False
"""


def test_import_turns_off_dns_over_https_of_dnspython() -> None:
    """
    A new process, because the tests imported the library before.
    """
    pytest.importorskip("dns._features")
    package_root = Path(wb_mqtt_lib.__file__).parent.parent
    subprocess.run(
        [sys.executable, "-c", _DOH_CHECK],
        check=True,
        env={**os.environ, "PYTHONPATH": str(package_root)},
        timeout=30,
    )
