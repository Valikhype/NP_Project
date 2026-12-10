from dataclasses import dataclass
import json
import math


MAX_ELEMENTS = 5_000_000
MAX_WORKERS = 32

class ValidationError(Exception):
    pass 

@dataclass(slots=True)
class Request:
    array: list
    workers: int

def _reject(constant):
    raise ValueError(f"bad constant: {constant}")

def parse_request(body: bytes) -> Request:
    try:
        obj = json.loads(body.decode("utf-8"), parse_constant=_reject)
    except (ValueError, RecursionError) as e:
        raise ValidationError("invalid JSON") from e

    if not isinstance(obj, dict):
        raise ValidationError("root must be an object")
    if set(obj) != {"type", "array", "workers"}:
        raise ValidationError("unexpected or missing fields")
    if obj["type"] != "sort":
        raise ValidationError("unknown type")

    array = obj["array"]
    if not isinstance(array, list):
        raise ValidationError("array must be a list")
    if not 1 <= len(array) <= MAX_ELEMENTS:
        raise ValidationError("array length out of range")
    for x in array:
        if isinstance(x, bool) or not isinstance(x, (int, float)):
            raise ValidationError("array elements must be numbers")
        if isinstance(x, float) and not math.isfinite(x):
            raise ValidationError("non-finite number")

    workers = obj["workers"]
    if isinstance(workers, bool) or not isinstance(workers, int):
        raise ValidationError("workers must be an integer")
    if not 1 <= workers <= MAX_WORKERS:
        raise ValidationError("workers out of range")

    return Request(array=array, workers=workers)   