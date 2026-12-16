"""Package CLI entrypoint delegating to loader.load.main."""

from __future__ import annotations

from loader.load import main

if __name__ == "__main__":
    raise SystemExit(main())
