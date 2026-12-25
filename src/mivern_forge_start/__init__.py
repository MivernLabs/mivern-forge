"""Console entry point that can handle an interrupt while Forge imports."""

import sys


def main() -> int:
    try:
        from mivern_forge.cli_entry import console

        return console()
    except KeyboardInterrupt:
        print("forge: Interrupted", file=sys.stderr)
        return 130
