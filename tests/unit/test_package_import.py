import pytest

import payment_processor

pytestmark = pytest.mark.unit


def test_package_can_be_imported() -> None:
    assert payment_processor.__version__ == "0.1.0"
