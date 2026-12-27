import re
import sys
from pathlib import Path

from clean_files import clean, list_files

from mivern_forge import Pipeline, Step


def tokenize(shard: Path) -> list[str]:
    return re.findall(r"[a-z0-9]+", shard.read_text(encoding="utf-8").lower())


def count(tokens: list[list[str]]) -> dict[str, int]:
    return {"files": len(tokens), "tokens": sum(len(part) for part in tokens)}


def main() -> None:
    files = Step("files", list_files)
    cleaned = Step("clean", clean, each={"file": files.output}, replay_safe=True, cache="reuse")
    tokens = Step(
        "tokenize", tokenize, each={"shard": cleaned.output}, replay_safe=True, cache="reuse"
    )
    total = Step("count", count, inputs={"tokens": tokens.output})
    pipeline = Pipeline(
        "tokenize-files",
        [files, cleaned, tokens, total],
        base_dir=Path(__file__).parent,
        concurrency=2,
    )
    run_id = sys.argv[1] if len(sys.argv) > 1 else "first"
    print(pipeline.run("token-runs", run_id=run_id)[total].value)


if __name__ == "__main__":
    main()
