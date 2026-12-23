"""Vendor-managed authentication with optional browser handoff and session reuse.

No passwords, private keys, access tokens or refresh tokens are written here.
The optional handoff directory holds only short-lived authorization URLs.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import os
from pathlib import Path
import uuid


_active_session = ContextVar('retail_snowflake_session', default=None)


class BorrowedConnection:
    def __init__(self, connection):
        self.connection = connection

    def __getattr__(self, name):
        return getattr(self.connection, name)

    def close(self):
        # The session context, not individual pipeline stages, owns this handle.
        pass


def connect_with_browser_handoff(connector, **kwargs):
    directory = os.environ.get('SNOWFLAKE_AUTH_REQUEST_DIR')
    browser_auth = str(kwargs.get('authenticator', '')).upper() in {
        'OAUTH_AUTHORIZATION_CODE', 'EXTERNALBROWSER',
    }
    if browser_auth:
        # dbt enables the SDK's temporary credential cache by default. An
        # interactive portfolio run does not need to persist that credential.
        kwargs['client_store_temporary_credential'] = False
    path = None
    if directory and browser_auth:
        root = Path(directory)
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = root / f'{uuid.uuid4()}.json'

        def request_browser(url):
            # PKCE and token exchange remain entirely inside the Snowflake SDK.
            # A UI controller/user opens this URL; no browser session is extracted.
            with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w') as f:
                json.dump({'url': url}, f)
            print('Snowflake browser sign-in requested.', flush=True)

        kwargs['open_external_browser_callback'] = request_browser
    try:
        return connector(**kwargs)
    finally:
        if path is not None:
            path.unlink(missing_ok=True)


def _native_connection():
    import snowflake.connector
    mode = os.environ.get('SNOWFLAKE_AUTHENTICATOR', 'SNOWFLAKE_JWT').upper()
    if mode not in {'SNOWFLAKE_JWT', 'OAUTH_AUTHORIZATION_CODE'}:
        raise ValueError('Use SNOWFLAKE_JWT or OAUTH_AUTHORIZATION_CODE for SNOWFLAKE_AUTHENTICATOR')
    kwargs = dict(
        account=os.environ['SNOWFLAKE_ACCOUNT'], user=os.environ['SNOWFLAKE_USER'],
        authenticator=mode,
        role=os.environ.get('SNOWFLAKE_ROLE', 'RETAIL_ENGINEER'),
        warehouse=os.environ.get('SNOWFLAKE_WAREHOUSE', 'RETAIL_WH'),
        database=os.environ.get('SNOWFLAKE_DATABASE', 'RETAIL_DEV'),
        schema='RAW', paramstyle='qmark',
        login_timeout=int(os.environ.get('SNOWFLAKE_LOGIN_TIMEOUT', '120')),
        session_parameters={'QUERY_TAG': 'retail-portfolio', 'STATEMENT_TIMEOUT_IN_SECONDS': 120},
    )
    if mode == 'SNOWFLAKE_JWT':
        kwargs['private_key_file'] = os.environ['SNOWFLAKE_PRIVATE_KEY_PATH']
    return connect_with_browser_handoff(snowflake.connector.connect, **kwargs)


def connection():
    active = _active_session.get()
    return BorrowedConnection(active) if active is not None else _native_connection()


@contextmanager
def snowflake_session():
    """One SDK login/session for all raw batches and metadata/report operations."""
    native = _native_connection()
    token = _active_session.set(native)
    try:
        yield
    finally:
        _active_session.reset(token)
        native.close()
