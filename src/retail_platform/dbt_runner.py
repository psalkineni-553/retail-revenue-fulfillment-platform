"""Run dbt with the SDK's supported browser callback when a handoff is requested."""
import os
import sys


def main():
    if os.environ.get('SNOWFLAKE_AUTH_REQUEST_DIR'):
        import snowflake.connector
        from .snowflake_auth import connect_with_browser_handoff
        original = snowflake.connector.connect

        def connect(**kwargs):
            return connect_with_browser_handoff(original, **kwargs)

        snowflake.connector.connect = connect

    from dbt.cli.main import dbtRunner
    result = dbtRunner().invoke(sys.argv[1:])
    if not result.success:
        if result.exception:
            raise result.exception
        raise SystemExit(1)


if __name__ == '__main__':
    main()
