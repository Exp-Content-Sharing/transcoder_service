import pytest

def pytest_addoption(parser):
    parser.addoption(
        "--bin-path", action="store", default="../../build/transcoder", help="Path to transcoder binary"
    )

@pytest.fixture
def bin_path(request):
    return request.config.getoption("--bin-path")
