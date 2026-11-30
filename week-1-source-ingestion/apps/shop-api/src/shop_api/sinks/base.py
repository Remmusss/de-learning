from typing import Any, Protocol

Keyed = tuple[str, dict[str, Any]]


class EventSink(Protocol):
    def send_batch(self, items: list[Keyed]) -> None: ...

    def close(self) -> None: ...
