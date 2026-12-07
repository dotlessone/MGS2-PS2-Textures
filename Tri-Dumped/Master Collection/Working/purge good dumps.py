from __future__ import annotations

import csv
import hashlib
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

CSV_PATHS = (
    Path(r"F:\Mod_Dev\MGS3\MGS3-PS2-Textures\Tri-Dumped\Master Collection\Metadata\mgs3_mc_tri_dumped_metadata.csv"),
    Path(r"F:\Mod_Dev\MGS2\MGS2-PS2-Textures\Tri-Dumped\Master Collection\Metadata\mgs2_mc_tri_dumped_metadata.csv"),
)

ROOT_DIR = Path(__file__).resolve().parent
MAX_WORKERS = min(32, (os.cpu_count() or 8) * 2)

DRY_RUN = False

READ_CHUNK_SIZE = 1024 * 1024


def load_known_textures() -> dict[str, set[str]]:
    """
    Returns:
        {
            "texture_name": {
                "sha1_hash_1",
                "sha1_hash_2",
            }
        }
    """

    known_textures: dict[str, set[str]] = {}

    for csv_path in CSV_PATHS:
        if not csv_path.is_file():
            raise FileNotFoundError(f"CSV file not found: {csv_path}")

        with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
            reader = csv.DictReader(csv_file)

            required_columns = {
                "texture_name",
                "mc_tri_dumped_sha1",
            }

            fieldnames = set(reader.fieldnames or [])
            missing_columns = required_columns - fieldnames

            if missing_columns:
                raise ValueError(
                    f"{csv_path} is missing required columns: "
                    f"{sorted(missing_columns)}"
                )

            for row in reader:
                texture_name = (row.get("texture_name") or "").strip()
                sha1 = (row.get("mc_tri_dumped_sha1") or "").strip().lower()

                if not texture_name or not sha1:
                    continue

                known_textures.setdefault(texture_name.casefold(), set()).add(sha1)

    return known_textures


def calculate_sha1(path: Path) -> str:
    sha1 = hashlib.sha1()

    with path.open("rb") as file:
        while chunk := file.read(READ_CHUNK_SIZE):
            sha1.update(chunk)

    return sha1.hexdigest()


def process_png(
    png_path: Path,
    known_textures: dict[str, set[str]],
) -> tuple[Path, str, str]:
    """
    Returns:
        (path, status, sha1)

    Status is one of:
        deleted
        matched
        kept
        error
    """

    try:
        texture_name = png_path.stem.casefold()
        known_hashes = known_textures.get(texture_name)

        # No CSV entry with this texture name, so hashing is unnecessary.
        if not known_hashes:
            return png_path, "kept", ""

        sha1 = calculate_sha1(png_path)

        if sha1.lower() not in known_hashes:
            return png_path, "kept", sha1

        if DRY_RUN:
            return png_path, "matched", sha1

        png_path.unlink()
        return png_path, "deleted", sha1

    except Exception as exception:
        return png_path, f"error: {exception}", ""


def main() -> int:
    try:
        known_textures = load_known_textures()
    except Exception as exception:
        print(f"Error loading metadata: {exception}")
        return 1

    png_files = [
        path
        for path in ROOT_DIR.rglob("*")
        if path.is_file() and path.suffix.casefold() == ".png"
    ]

    png_files.sort(key=lambda path: str(path).casefold())

    print(f"Root directory: {ROOT_DIR}")
    print(f"Metadata texture names: {len(known_textures):,}")
    print(f"PNG files found: {len(png_files):,}")
    print(f"Worker threads: {MAX_WORKERS}")
    print(f"Dry run: {DRY_RUN}")
    print()

    deleted_count = 0
    matched_count = 0
    kept_count = 0
    error_count = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(process_png, png_path, known_textures): png_path
            for png_path in png_files
        }

        for future in as_completed(futures):
            png_path, status, sha1 = future.result()
            relative_path = png_path.relative_to(ROOT_DIR)

            if status == "deleted":
                deleted_count += 1
                print(f"[DELETED] {relative_path}")

            elif status == "matched":
                matched_count += 1
                print(f"[MATCH]   {relative_path}")

            elif status == "kept":
                kept_count += 1

            else:
                error_count += 1
                print(f"[ERROR]   {relative_path}: {status.removeprefix('error: ')}")

    print()
    print("Finished.")
    print(f"Deleted: {deleted_count:,}")

    if DRY_RUN:
        print(f"Matching files: {matched_count:,}")

    print(f"Kept: {kept_count:,}")
    print(f"Errors: {error_count:,}")

    return 1 if error_count else 0


if __name__ == "__main__":
    raise SystemExit(main())
    raise SystemExit(main())