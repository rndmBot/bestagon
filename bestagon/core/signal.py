import inspect
import logging
from typing import Callable, Tuple


logger = logging.getLogger(__name__)


class Signal:
    def __init__(self, *types):
        self._types = types
        self._slots = list()  # TODO - maybe it is a good idea to keep weak references to methods here?

    @property
    def slots(self) -> Tuple[Callable, ...]:
        return tuple(self._slots)

    def connect(self, slot: Callable) -> None:
        try:
            inspect.signature(slot).bind(*self._types)
        except TypeError:
            raise TypeError(
                f'Failed to connect slot {slot}: '
                f'the slot signature is not compatible with Signal{self._types}'
            )

        if slot in self.slots:
            return

        self._slots.append(slot)

    def disconnect(self, slot: Callable) -> None:
        if slot in self._slots:
            self._slots.remove(slot)

    def disconnect_all(self) -> None:
        self._slots.clear()

    def emit(self, *args) -> None:
        if len(args) != len(self._types) or not all(
                isinstance(a, t) for a, t in zip(args, self._types)
        ):
            raise TypeError(f"Expected {self._types}, got {args}")

        for slot in self.slots:
            try:
                slot(*args)
            except Exception:
                logger.exception(f'Slot {slot} execution failed')
