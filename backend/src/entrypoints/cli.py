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

    def _cli_command(argv: list[str]) -> str | None:
        for arg in argv:
            if arg == "--":
                continue
            if arg.startswith("-"):
                continue
            return arg
        return None

    class _ReplayParser(argparse.ArgumentParser):
        def error(self, message: str) -> None:
            self.print_usage(sys.stderr)
            print(f"error: {message}", file=sys.stderr)
            raise SystemExit(1)

    parser_cls = (
        _ReplayParser if _cli_command(sys.argv[1:]) == "offline-replay" else argparse.ArgumentParser
    )
    parser = parser_cls(prog="python -m entrypoints.cli")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("verify-db-baseline")
    replay = subparsers.add_parser("offline-replay")
    replay.add_argument("--tenant-id", required=True)
    replay.add_argument("--run-id", required=True)
    replay.add_argument("--checkpoint-id")
    argv = list(sys.argv[1:])
    # origin/main accepted a trailing `--` on the legacy positional command.
    if _cli_command(argv) == "verify-db-baseline":
        argv = [arg for arg in argv if arg != "--"]
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code
        if code in (0, None):
            return 0
        return code if isinstance(code, int) else 1
    try:
        settings = NexaSettings.from_env()
    except Exception as exc:
        print(str(exc) or exc.__class__.__name__, file=sys.stderr)
        return 1
    database_url = (settings.database_url or "").strip()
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
        payload = json.dumps(report, ensure_ascii=False, allow_nan=False)
        payload.encode("utf-8")
        sys.stdout.write(payload)
        sys.stdout.write("\n")
    except Exception as exc:
        print(str(exc) or exc.__class__.__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
