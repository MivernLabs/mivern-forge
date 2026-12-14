from averages import Averages

from mivern_forge import Pipeline, Step


def main() -> None:
    adapter = Averages(digits=2)
    mean = Step("mean", adapter.mean, inputs={"values": [1, 1, 5]})
    result = Pipeline("configured-average", [mean]).run("adapter-runs", run_id="first")
    print(result[mean].value)


if __name__ == "__main__":
    main()
