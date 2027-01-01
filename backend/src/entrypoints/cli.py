from nexa.composition import AppContainer, NexaSettings, run_offline_replay
from nexa.composition.wiring import wire_cli


def create_cli_container() -> AppContainer:
    return wire_cli(NexaSettings.from_env())


def main() -> int:
    import argparse
    import asyncio
    import json
    import sys

    from nexa.composition.wiring import verify_db_baseline

    parser = argparse.ArgumentParser(prog="python -m entrypoints.cli")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("verify-db-baseline")
    replay = subparsers.add_parser("offline-replay")
    replay.add_argument("--tenant-id", required=True)
    replay.add_argument("--run-id", required=True)
    replay.add_argument("--checkpoint-id")
    args = parser.parse_args()
    settings = NexaSettings.from_env()
    database_url = settings.database_url
    if not database_url:
        parser.exit(1, "Set DATABASE_URL to a PostgreSQL database.\n")
    if args.command == "verify-db-baseline":
        try:
            verify_db_baseline(database_url)
        except RuntimeError as exc:
            print(exc, file=sys.stderr)
            return 1
        print("Database baseline verified.")
        return 0
    try:
        report = asyncio.run(
            run_offline_replay(
                settings,
                tenant_id=args.tenant_id,
                run_id=args.run_id,
                checkpoint_id=args.checkpoint_id,
            )
        )
    except Exception as exc:
        print(str(exc) or exc.__class__.__name__, file=sys.stderr)
        return 1
    json.dump(report, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
