import logging
from abc import ABC, abstractmethod
from typing import Dict, Type, Callable

from bestagon.core.message import DomainEvent, DomainEventMetadata


logger = logging.getLogger(__name__)


class EventProcessor(ABC):
    @abstractmethod
    def get_event_routing(self) -> Dict[Type[DomainEvent], Callable]:
        """Reimplement to provide reaction to the specific domain event"""
        raise NotImplementedError

    async def process_event(self, domain_event: DomainEvent, metadata: DomainEventMetadata) -> None:

        routing = self.get_event_routing()
        if type(domain_event) not in routing:
            raise InvalidDomainEventTypeException(
                ''
            )

        if not routing:
            logger.warning(f'Empty event routing for event_processor {self.name}')
        handler = routing.get(type(domain_message.event))
        if handler is not None:
            await handler(domain_message)