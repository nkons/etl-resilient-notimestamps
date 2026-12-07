"""Allow ``python -m du_chapters`` as an alternative to the ``du-etl`` script."""

import sys

from du_chapters.cli import main

if __name__ == "__main__":
    sys.exit(main())
