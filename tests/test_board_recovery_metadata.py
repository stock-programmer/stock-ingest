from unittest.mock import Mock

import pytest
from requests.exceptions import ReadTimeout, SSLError

from stock_ingest.board_cli import Collector, error_metadata, terminal_state
from stock_ingest.transport import SourceError


def test_wrapped_timeout_preserves_safe_types_without_request_url_or_secret(tmp_path):
    cause = ReadTimeout('https://example.invalid/?token=secret')
    error = SourceError('connection failed: secret')
    error.__cause__ = cause
    collector = Collector(Mock(), tmp_path)
    collector.failure({'source': 'eastmoney', 'board_type': 'industry', 'code': 'BK1'}, 'catalog', error)
    item = collector.state['errors'][0]
    assert item['error_types'] == ['SourceError', 'ReadTimeout']
    assert item['http_statuses'] == []
    assert 'secret' not in str(item)


def test_http_access_status_and_certificate_identity_are_retained():
    assert error_metadata(SourceError('forbidden', http_status=403)) == {
        'error_types': ['SourceError'], 'http_statuses': [403]}
    wrapped = SourceError('tls error')
    wrapped.__cause__ = SSLError('certificate issue')
    assert error_metadata(wrapped)['error_types'] == ['SourceError', 'SSLError']


def test_terminal_failure_saves_type_chain(tmp_path):
    collector = Collector(Mock(), tmp_path)
    cause = ReadTimeout('secret')
    error = SourceError('unavailable')
    error.__cause__ = cause
    with pytest.raises(SourceError), terminal_state(collector):
        raise error
    assert collector.state['status'] == 'FAILED'
    assert collector.state['error_types'] == ['SourceError', 'ReadTimeout']
    assert 'secret' not in str(collector.state)


def test_exception_chain_cycle_is_bounded():
    error = SourceError('error')
    error.__cause__ = error
    assert error_metadata(error)['error_types'] == ['SourceError']
