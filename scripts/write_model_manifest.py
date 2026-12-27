"""Record the SHA-256 of every versioned model file after a training."""
import hashlib
import json
from pathlib import Path

MODELS = Path(__file__).resolve().parents[1] / "models"


def main():
    files = [p for p in sorted(MODELS.rglob("*")) if p.is_file() and p.name not in {"manifest.json", ".gitkeep", "_SUCCESS"}
             and p.suffix != ".crc"]
    content = {"features": 21, "files": {p.relative_to(MODELS).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in files}}
    (MODELS / "manifest.json").write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8", newline="\n")
    print("MODEL_MANIFEST_WRITTEN", len(files))


if __name__ == "__main__":
    main()
