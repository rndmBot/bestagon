import asyncio
import logging
from abc import ABC, abstractmethod
from enum import Enum
from typing import Dict, Type, Callable

from bestagon.core.aggregate import Aggregate
from bestagon.core.checkpoint_store import CheckpointStore, Checkpoint
from bestagon.core.event_store import EventStore, EventStoreSubscription
from bestagon.core.exceptions import InvalidDomainEventTypeException, BestagonError
from bestagon.core.mapper import to_domain_message
from bestagon.core.message import DomainEvent, DomainEventMetadata, CommandMetadata
from bestagon.core.registry import event_type_registry
from bestagon.core.repository import EventSourcedRepository
from bestagon.core.signal import Signal

logger = logging.getLogger(__name__)


class InvalidEventProcessorRunnerStateError(BestagonError):
    pass


class EmptyEventRoutingError(BestagonError):
    pass


class EventProcessor(ABC):
    @property
    def event_processor_name(self) -> str:
        return self.get_event_processor_name()

    @abstractmethod
    def get_event_routing(self) -> Dict[Type[DomainEvent], Callable]:
        """Reimplement to provide reaction to the specific domain event"""
        raise NotImplementedError

    @abstractmethod
    def get_event_processor_name(self) -> str:
        # TODO - it still a problem, a lot of things are tied to the name of event processor.
        raise NotImplementedError

    async def process_event(self, domain_event: DomainEvent, metadata: DomainEventMetadata) -> None:
        routing = self.get_event_routing()  # TODO - rebuilds event routing each time, smells
        handler = routing.get(type(domain_event))
        if handler is not None:
            await handler(domain_event, metadata)
        else:
            raise InvalidDomainEventTypeException(
                f'Failed to process event {type(domain_event)} for {self.event_processor_name} event processor: '
                f'provided event is not present in the event routing.'
            )

    async def initialize(self) -> None:
        pass

    async def shutdown(self) -> None:
        pass


class Application(EventProcessor):
    def __init__(self, repository: EventSourcedRepository):
        self._repository = repository

    async def save(self, aggregate: Aggregate, command_metadata: CommandMetadata) -> None:
        await self._repository.save(aggregate=aggregate, command_metadata=command_metadata)


class Projection(EventProcessor):
    # TODO - refactor projections in adapters, they still use old interface
    @abstractmethod
    async def drop(self) -> None:
        raise NotImplementedError


class Automation(EventProcessor):
    pass


class Relay(EventProcessor):
    pass


class EventProcessorRunner:
    created = Signal(str)  # ID
    started = Signal(str)  # ID
    stopped = Signal(str)  # ID
    failed = Signal(str, str)  # ID, exception

    class State(Enum):
        CREATED = 'created'
        RUNNING = 'running'
        STOPPING = 'stopping'
        STOPPED = 'stopped'
        FAILED = 'failed'

    # TODO - error policy
    # TODO - retry policy

    def __init__(self, event_processor: EventProcessor, checkpoint_store: CheckpointStore):
        self._event_processor = event_processor
        self._checkpoint_store = checkpoint_store
        self._state = self.State.CREATED

        self._subscription: EventStoreSubscription = None
        self._task: asyncio.Task = None

    @property
    def checkpoint_store(self) -> CheckpointStore:
        return self._checkpoint_store

    @property
    def state(self) -> State:
        return self._state

    async def _consume_subscription(self) -> None:
        self._state = self.State.RUNNING  # TODO - should it really be here, maybe it is better to put it to start?
        while self.state == self.State.RUNNING:
            try:
                event_store_event = await self._subscription.next_event()
                domain_message = to_domain_message(event_store_event=event_store_event)
                checkpoint = Checkpoint(name=self.get_checkpoint_name(), value=event_store_event.commit_position)

                # TODO - the system currently assumes that each event handler is idempotent, address this problem in future versions
                await self._event_processor.process_event(domain_event=domain_message.event, metadata=domain_message.metadata)
                await self._checkpoint_store.set_checkpoint(checkpoint)
            except StopAsyncIteration:
                # TODO - When a subscription ends normally (StopAsyncIteration), the state stays RUNNING with a dead task. It should become STOPPED.
                logger.debug(f'Subscription {self._subscription.name} stopped.')
                break
            except Exception as e:
                # TODO - exeptions should be handled according to error policy
                # TODO - retries should be handler according to retry policy
                logger.warning(
                    f'ACHTUNG - {self.__class__.__qualname__} for event processor {self._event_processor.event_processor_name} critically failed: '
                )
                logger.exception(e)
                self._state = self.State.FAILED

    def get_checkpoint_name(self) -> str:
        return f'{self.get_subscription_name()}_checkpoint'

    def get_subscription_name(self) -> str:
        # TODO - still dangerous - change the event processor name and everything all events will be replayed from start
        return f'{self._event_processor.get_event_processor_name()}_subscription'

    async def start(self) -> None:
        allowed_states = (self.State.CREATED, self.State.STOPPED)
        if self.state not in allowed_states:
            raise InvalidEventProcessorRunnerStateError(
                f'Failed to start {self.__class__.__qualname__} for event processor {self._event_processor.event_processor_name}: '
                f'event processor runner can only be started from {allowed_states} states, '
                f'current_state - {self.state}'
            )

        # TODO - BUG - if start is called twice then it will create two tasks
        self._task = asyncio.create_task(self._consume_subscription(), name=f'{self._event_processor.event_processor_name}_subscription_task')

    async def stop(self) -> None:
        # TODO - BUG - raises error if runner failed
        if self.state != self.State.RUNNING:
            raise InvalidEventProcessorRunnerStateError(
                f'Failed to stop {self.__class__.__qualname__} for event processor {self._event_processor.event_processor_name}: '
                f'only {self.State.RUNNING} event processor runner can be stopped.'
            )

        self._state = self.State.STOPPING
        logger.info(f'Stopping {self.__class__.__qualname__} for event processor {self._event_processor.event_processor_name}')

        # ------------------------------- #
        # TODO - BUG - hangs on idle event store, the subscription should be stopped or task should be cancelled
        await self._task
        # ------------------------------- #

        self._state = self.State.STOPPED
        logger.info(f'{self.__class__.__qualname__} for event processor {self._event_processor.event_processor_name} have been stopped.')

    async def subscribe(self, event_store: EventStore) -> None:
        if self.state not in (self.State.CREATED, self.State.STOPPED):
            raise InvalidEventProcessorRunnerStateError(
                f'Failed to subscribe to event store for event processor {self._event_processor.event_processor_name}: '
                f'event processor runner should be "{self.State.STOPPED.value}" or "{self.State.CREATED}" '
                f'to be able to subscribe to event store.'
            )

        # Get event types to subscribe to
        event_types = list()
        for event_class in self._event_processor.get_event_routing().keys():
            types = event_type_registry.get_event_types(event_class)
            event_types.extend(types)

        # Do not subscribe if event routing is empty
        if not event_types:
            raise EmptyEventRoutingError(
                f'Failed to subscribe to event store for event processor {self._event_processor.event_processor_name}: '
                f'event processor\'s event routing is empty, nothing to subscribe to.'
            )

        # Stop the existing subscription
        if self._subscription is not None and self._subscription.is_running():
            logger.info(f'{self.__class__.__qualname__} "{self._event_processor.event_processor_name}": '
                        f'stopping existing subscription...')
            await self._subscription.stop()

        last_checkpoint = await self._checkpoint_store.get_checkpoint(name=self.get_checkpoint_name())
        subscription = await event_store.create_subscription_to_events(
            subscription_name=self.get_subscription_name(),
            event_types=event_types,
            last_commit_position=last_checkpoint.value
        )
        self._subscription = subscription
        logger.info(
            f'{self.__class__.__qualname__} for event processor {self._event_processor.event_processor_name} '
            f'subscribed to event store from position "{last_checkpoint.value}"'
        )
