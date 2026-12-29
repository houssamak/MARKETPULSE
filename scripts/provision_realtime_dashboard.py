"""Initialize only the realtime dashboard in the Superset application context."""

import sys


def main() -> None:
    from superset.app import create_app

    sys.path.insert(0, "/opt/marketpulse")
    app = create_app()
    with app.app_context():
        from provision_marketpulse_realtime import provision
        print(provision())


if __name__ == "__main__":
    main()
