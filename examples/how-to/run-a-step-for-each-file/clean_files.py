import sys
from hashlib import sha256
from pathlib import Path

from mivern_forge import FileExport, Pipeline, Step, current_task_context

RAW = Path(__file__).parent / "raw"


def digest(data: bytes) -> str:
    return sha256(data).hexdigest()[:16]


def list_files() -> list[dict[str, str]]:
    # The digest gives a changed file a new value, so Forge does not reuse its old result.
    return [
        {"name": path.name, "digest": digest(path.read_bytes())}
        for path in sorted(RAW.glob("*.txt"))
    ]


def clean(file: dict[str, str]) -> FileExport:
    data = (RAW / file["name"]).read_bytes()
    if digest(data) != file["digest"]:
        raise ValueError(f"{file['name']} changed after Forge listed it. Start a new run")
    lines = [" ".join(line.split()) for line in data.decode("utf-8").splitlines()]
    kept = [line for line in dict.fromkeys(lines) if line]
    if not kept:
        raise ValueError(f"{file['name']} has no text")
    path = current_task_context().workdir / "clean.txt"
    path.write_text("\n".join(kept) + "\n", encoding="utf-8")
    return FileExport(path)


def join(parts: list[Path]) -> FileExport:
    path = current_task_context().workdir / "corpus.txt"
    with path.open("w", encoding="utf-8") as corpus:
        for part in parts:
            with part.open(encoding="utf-8") as lines:
                corpus.writelines(lines)
    return FileExport(path)


def main() -> None:
    files = Step("files", list_files)
    cleaned = Step("clean", clean, each={"file": files.output}, replay_safe=True, cache="reuse")
    corpus = Step("corpus", join, inputs={"parts": cleaned.output})
    pipeline = Pipeline(
        "clean-files", [files, cleaned, corpus], base_dir=Path(__file__).parent, concurrency=2
    )
    run_id = sys.argv[1] if len(sys.argv) > 1 else "first"
    result = pipeline.run("file-runs", run_id=run_id)
    print(result[corpus].value.path.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
