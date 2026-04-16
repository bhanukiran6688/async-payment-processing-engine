from __future__ import annotations

import argparse
from pathlib import Path


DEFAULT_FILES = [
    Path("data/state.db"),
    Path("data/state.db-shm"),
    Path("data/state.db-wal"),
    Path("data/seed_events.json"),
    Path("data/burst_events.json"),
]


def main() -> None:
    parser = argparse.ArgumentParser(description="Reset local runtime state files.")
    parser.add_argument(
        "--keep-json",
        action="store_true",
        help="Keep generated JSON event files.",
    )
    args = parser.parse_args()

    files_to_remove = list(DEFAULT_FILES)
    if args.keep_json:
        files_to_remove = [
            path for path in files_to_remove if path.suffix != ".json"
        ]

    removed_any = False
    for path in files_to_remove:
        if path.exists():
            path.unlink()
            removed_any = True
            print(f"Removed: {path}")

    Path("data").mkdir(parents=True, exist_ok=True)
    gitkeep = Path("data/.gitkeep")
    if not gitkeep.exists():
        gitkeep.touch()

    if not removed_any:
        print("Nothing to reset.")

    print("Local runtime state reset complete.")


if __name__ == "__main__":
    main()
    
'''
python scripts/seed_events.py --count 25
python scripts/run_burst.py --batches 3 --batch-size 25 --interval-ms 50 --duplicate-ratio 0.10
python scripts/reset_state.py
'''