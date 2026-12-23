import json
import os

import pytest

from retail_platform import snowflake_auth


class Connection:
    def __init__(self):
        self.closes = 0

    def close(self):
        self.closes += 1


def test_multiple_stages_share_one_login_without_closing_session(monkeypatch):
    opened = []

    def factory():
        native = Connection()
        opened.append(native)
        return native

    monkeypatch.setattr(snowflake_auth, '_native_connection', factory)
    with snowflake_auth.snowflake_session():
        first = snowflake_auth.connection()
        second = snowflake_auth.connection()
        assert first.connection is second.connection
        first.close()
        second.close()
        assert opened[0].closes == 0
    assert len(opened) == 1
    assert opened[0].closes == 1
    assert snowflake_auth._active_session.get() is None


def test_failed_stage_closes_session_and_does_not_reuse_it(monkeypatch):
    native = Connection()
    monkeypatch.setattr(snowflake_auth, '_native_connection', lambda: native)
    with pytest.raises(RuntimeError, match='stage failed'):
        with snowflake_auth.snowflake_session():
            raise RuntimeError('stage failed')
    assert native.closes == 1
    assert snowflake_auth._active_session.get() is None


def test_browser_handoff_is_private_and_removed_after_login(tmp_path, monkeypatch):
    monkeypatch.setenv('SNOWFLAKE_AUTH_REQUEST_DIR', str(tmp_path/'requests'))
    native = Connection()

    def sdk(**kwargs):
        assert kwargs['client_store_temporary_credential'] is False
        kwargs['open_external_browser_callback']('https://example.snowflakecomputing.com/oauth/authorize?state=example')
        paths = list((tmp_path/'requests').glob('*.json'))
        assert len(paths) == 1
        assert set(json.loads(paths[0].read_text())) == {'url'}
        assert os.stat(paths[0]).st_mode & 0o777 == 0o600
        return native

    result = snowflake_auth.connect_with_browser_handoff(sdk, authenticator='OAUTH_AUTHORIZATION_CODE')
    assert result is native
    assert list((tmp_path/'requests').glob('*.json')) == []
