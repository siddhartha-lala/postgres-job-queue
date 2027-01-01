from dataclasses import dataclass
from collections.abc import Callable
from inspect import iscoroutinefunction


class PermanentError(Exception):
    """The handler knows another attempt cannot help."""


@dataclass(frozen=True)
class Task:
    handler: Callable
    max_attempts: int
    timeout: float
    replay_safe: bool


class Registry:
    def __init__(self):
        self.tasks = {}

    def task(self, name, *, max_attempts=1, timeout=300, replay_safe=False):
        if max_attempts < 1 or timeout <= 0 or (not replay_safe and max_attempts != 1):
            raise ValueError("Invalid task policy")

        def register(fn):
            if not iscoroutinefunction(fn):
                raise TypeError("Use an async handler")
            if not name or name in self.tasks:
                raise ValueError("Expected a unique task name")
            self.tasks[name] = Task(fn, max_attempts, timeout, replay_safe)
            return fn

        return register
