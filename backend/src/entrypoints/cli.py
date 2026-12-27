from nexa.composition import AppContainer, NexaSettings
from nexa.composition.wiring import wire_cli


def create_cli_container() -> AppContainer:
    return wire_cli(NexaSettings.from_env())


def main() -> int:
    import argparse
    import sys

    from nexa.composition.wiring import verify_db_baseline

    parser = argparse.ArgumentParser(prog="python -m entrypoints.cli")
    parser.add_argument("command", choices=["verify-db-baseline"])
    parser.parse_args()
    database_url = NexaSettings.from_env().database_url
    if not database_url:
        parser.exit(1, "Set DATABASE_URL to a PostgreSQL database.\n")
    try:
        verify_db_baseline(database_url)
    except RuntimeError as exc:
        print(exc, file=sys.stderr)
        return 1
    print("Database baseline verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
