# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import argparse

from .config import Settings
from .server import create_server


def main() -> None:
    parser = argparse.ArgumentParser(description="LakeSoul 4.0 MCP server")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--path", default=None)
    parser.add_argument("--transport", default="streamable-http")
    args = parser.parse_args()

    settings = Settings.from_env()
    if args.host is not None or args.port is not None or args.path is not None:
        from dataclasses import replace

        settings = replace(
            settings,
            host=args.host or settings.host,
            port=args.port if args.port is not None else settings.port,
            path=args.path or settings.path,
        )
    server = create_server(settings)
    server.run(
        transport=args.transport,
        host=settings.host,
        port=settings.port,
        path=settings.path,
        show_banner=False,
    )


if __name__ == "__main__":
    main()
