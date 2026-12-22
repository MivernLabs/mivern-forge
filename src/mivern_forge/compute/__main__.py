"""The entry point of the processes that ``local_job`` starts."""

import sys

from mivern_forge.compute.local import main

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
