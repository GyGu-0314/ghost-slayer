"""WP9: add the MongoDB MCP server (read-only) to Claude Desktop's config, using MONGODB_URI from .env.

    python scripts/setup_mcp_config.py            # write (keeps a .bak copy of the old config)
    python scripts/setup_mcp_config.py --remove   # take the entry out again (e.g. after the demo)

Writes into claude_desktop_config.json under mcpServers -> "ghostslayer-mongodb":
    command npx, args ["-y", "mongodb-mcp-server@latest", "--readOnly"],
    env {"MDB_MCP_CONNECTION_STRING": <from .env>}
The connection string goes only into that local file (outside the repo) and is never printed.
Restart Claude Desktop afterwards (quit it from the tray icon, then start it again).
"""
import argparse
import glob
import json
import os
import shutil
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
NAME = "ghostslayer-mongodb"


def config_paths() -> list[Path]:
    cands = []
    appdata, local = os.environ.get("APPDATA"), os.environ.get("LOCALAPPDATA")
    if appdata:
        cands.append(Path(appdata) / "Claude")
    if local:
        # custom data folder (seen on the user's PC: %LOCALAPPDATA%\Claude-Data\claude_<id>\) - preferred if present
        data = [Path(p).parent for p in glob.glob(os.path.join(local, "Claude-Data", "*", "claude_desktop_config.json"))]
        if data:
            return [d / "claude_desktop_config.json" for d in data]
        # Microsoft Store / MSIX install keeps its files here
        cands += [Path(p) for p in glob.glob(os.path.join(local, "Packages", "Claude_*", "LocalCache", "Roaming", "Claude"))]
    if sys.platform == "darwin":
        cands.append(Path.home() / "Library/Application Support/Claude")
    existing = [d for d in cands if d.is_dir()]
    return [d / "claude_desktop_config.json" for d in (existing or cands[:1])]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--remove", action="store_true")
    a = ap.parse_args()
    from dotenv import dotenv_values
    uri = dotenv_values(REPO / ".env").get("MONGODB_URI")
    if not uri and not a.remove:
        sys.exit("MONGODB_URI missing in .env")
    for p in config_paths():
        cfg = {}
        if p.exists() and p.read_text(encoding="utf-8").strip():
            cfg = json.loads(p.read_text(encoding="utf-8"))
            shutil.copy2(p, p.with_suffix(".json.bak"))
        servers = cfg.setdefault("mcpServers", {})
        if a.remove:
            servers.pop(NAME, None)
        else:
            args = ["-y", "mongodb-mcp-server@latest", "--readOnly"]
            # Windows: Claude Desktop starts the process without a shell, so npx (a .cmd shim) goes through cmd /c
            cmd = {"command": "cmd", "args": ["/c", "npx", *args]} if os.name == "nt" else {"command": "npx", "args": args}
            servers[NAME] = {**cmd, "env": {"MDB_MCP_CONNECTION_STRING": uri}}
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
        print(("removed" if a.remove else "wrote") + f" '{NAME}' in {p}")
        print("  MCP servers now configured:", ", ".join(servers) or "(none)")
    print("Next: quit Claude Desktop completely (tray icon -> Quit) and start it again.")


if __name__ == "__main__":
    main()
