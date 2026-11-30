"""Allows ``python -m lanfiledrop <command>`` without installing the package.

This is the invocation the README uses, because it works from a fresh clone
with nothing but a Python interpreter.
"""

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
