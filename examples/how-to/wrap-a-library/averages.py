from statistics import fmean

from pydantic import JsonValue

from mivern_forge.adapters.base import Adapter


class Averages(Adapter):
    cache = "reuse"
    replay_safe = True

    def __init__(self, *, digits: int) -> None:
        if type(digits) is not int or not 0 <= digits <= 8:
            raise ValueError("digits must be an integer from 0 through 8")
        self.digits = digits

    def configuration(self) -> dict[str, JsonValue]:
        return {"digits": self.digits}

    def mean(self, values: list[float]) -> float:
        if not values:
            raise ValueError("mean requires at least one value")
        return round(fmean(values), self.digits)
