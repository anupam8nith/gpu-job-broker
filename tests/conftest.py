import logging

import pytest

from broker.config import Settings
from broker.service import build_broker

logging.disable(logging.CRITICAL)

MIN = 60


@pytest.fixture
def make_broker(tmp_path):
    """Build a broker on files in a temp dir. Call again to simulate a restart."""

    def _make(**overrides):
        settings = Settings(
            db_path=str(tmp_path / "broker.db"),
            provider_db_path=str(tmp_path / "provider.db"),
            **overrides,
        )
        return build_broker(settings)

    return _make


class AlwaysFull:
    """Provider stand-in whose launches always fail with CapacityUnavailable."""

    def __init__(self, real):
        self.real = real
        self.calls = 0

    def launch_node(self, node_type, client_token):
        from broker.provider import CapacityUnavailable

        self.calls += 1
        raise CapacityUnavailable(node_type)

    def __getattr__(self, name):
        return getattr(self.real, name)
