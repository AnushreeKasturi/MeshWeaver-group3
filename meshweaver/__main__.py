"""``python -m meshweaver`` runs the ``meshweaver`` command."""

import sys

from .cli import main

sys.exit(main())
