"""Console entry point that can handle an interrupt while Forge imports."""

import os
import sys


def main() -> int:
    try:
        from mivern_forge.cli import main as run

        return run(force_exit=os._exit)
    except KeyboardInterrupt:
        print("forge: Interrupted", file=sys.stderr)
        return 130
