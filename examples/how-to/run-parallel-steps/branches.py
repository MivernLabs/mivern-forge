from pathlib import Path

from mivern_forge import Pipeline, Step
from mivern_forge.adapters.execution import LocalExecutor


def prepare() -> str:
    return "ready"


def count_words(text: str) -> int:
    return len(text.split())


def count_letters(text: str) -> int:
    return sum(character.isalpha() for character in text)


def summarize(words: int, letters: int) -> dict[str, int]:
    return {"words": words, "letters": letters}


def main() -> None:
    ready = Step("ready", prepare)
    text = "Forge runs steps"
    words = Step("words", count_words, inputs={"text": text}, needs=[ready])
    letters = Step("letters", count_letters, inputs={"text": text}, needs=[ready])
    summary = Step("summary", summarize, inputs={"words": words.output, "letters": letters.output})

    pipeline = Pipeline(
        "parallel-counts",
        [ready, words, letters, summary],
        base_dir=Path(__file__).parent,
        executor=LocalExecutor(concurrency=2),
    )
    print(pipeline.run("branch-runs")[summary].value)


if __name__ == "__main__":
    main()
