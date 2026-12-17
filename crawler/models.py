from enum import Enum
from dataclasses import dataclass

class Kind(str, Enum):
    OK = "ok"
    NOT_FOUND = "not_found"
    BLOCKED = "blocked"
    ERROR = "error"

    def __str__(self):
        return self.value

@dataclass #Decorators
class Result:
    kind: Kind
    data: dict | None = None
    why: str = ""
    retryable: bool = False