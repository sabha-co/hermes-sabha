"""Loads the plugin as the package Hermes loads it as, so its modules never collide with Hermes's own
top-level ones (Hermes has a ``cli`` of its own)."""

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

if "hermes_sabha" not in sys.modules:
    spec = importlib.util.spec_from_file_location("hermes_sabha", ROOT / "__init__.py",
                                                  submodule_search_locations=[str(ROOT)])
    package = importlib.util.module_from_spec(spec)
    sys.modules["hermes_sabha"] = package
    spec.loader.exec_module(package)
