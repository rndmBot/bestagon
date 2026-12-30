import datetime
import logging
from abc import ABC
from dataclasses import dataclass
from typing import Any, Tuple, List, cast
from uuid import uuid4

from bestagon.core.checkpoint_store import CheckpointStore
from bestagon.core.event_processor import Application, Projection, EventProcessor, EventProcessorRunner, Automation, Relay
from bestagon.core.event_store import EventStore
from bestagon.core.exceptions import BestagonError
from bestagon.core.message import Command, Query, TracingMetadata, CommandMetadata, CommandMessage
from bestagon.core.registry import command_handler_registry, query_handler_registry
from bestagon.core.repository import EventSourcedRepository

logger = logging.getLogger(__name__)


class EventProcessorNameError(BestagonError):
    pass


@dataclass(frozen=True)
class EventProcessorEnvelope:
    event_processor: EventProcessor
    runner: EventProcessorRunner | None


class EventSourcedSystem(ABC):
    def __init__(self, event_store: EventStore, checkpoint_store: CheckpointStore):
        self._event_store = event_store
        self._checkpoint_store = checkpoint_store
        self._repository = EventSourcedRepository(event_store=self._event_store)

        self._envelopes: List[EventProcessorEnvelope] = list()

    @property
    def applications(self) -> Tuple[Application, ...]:
        apps = tuple(envelope.event_processor for envelope in self._envelopes if isinstance(envelope.event_processor, Application))
        return apps

    @property
    def automations(self) -> Tuple[Automation, ...]:
        apps = tuple(envelope.event_processor for envelope in self._envelopes if isinstance(envelope.event_processor, Automation))
        return apps

    @property
    def checkpoint_store(self) -> CheckpointStore:
        return self._checkpoint_store

    @property
    def event_store(self) -> EventStore:
        return self._event_store

    @property
    def projections(self) -> Tuple[Projection, ...]:
        projs = tuple(envelope.event_processor for envelope in self._envelopes if isinstance(envelope.event_processor, Projection))
        return projs

    @property
    def relays(self) -> Tuple[Relay, ...]:
        relays = tuple(envelope.event_processor for envelope in self._envelopes if isinstance(envelope.event_processor, Relay))
        return relays

    @property
    def repository(self) -> EventSourcedRepository:
        return self._repository

    async def _init_envelope(self, envelope: EventProcessorEnvelope) -> None:
        await envelope.event_processor.initialize()
        if envelope.runner is not None:
            await envelope.runner.subscribe(self.event_store)
            await envelope.runner.start()

    @staticmethod
    async def _shutdown_envelope(envelope: EventProcessorEnvelope) -> None:
        if envelope.runner is not None:
            await envelope.runner.stop()
        await envelope.event_processor.shutdown()

    def add_event_processor(self, proc: EventProcessor) -> None:
        existing_names = tuple(envelope.event_processor.event_processor_name for envelope in self._envelopes)
        if proc.event_processor_name in existing_names:
            raise EventProcessorNameError(
                f'Failed to add event processor "{proc.event_processor_name}": '
                f'event processor with name "{proc.event_processor_name}" was already added to the system.'
            )

        if not proc.get_event_routing():
            logger.info(
                f'No runner created for event processor "{proc.event_processor_name}": '
                f'the event processor\'s event routing is empty.'
            )
            runner = None
        else:
            runner = EventProcessorRunner(event_processor=proc, checkpoint_store=self.checkpoint_store)

        envelope = EventProcessorEnvelope(event_processor=proc, runner=runner)
        self._envelopes.append(envelope)

    @staticmethod
    async def execute_command(command: Command, tracing_metadata: TracingMetadata | None) -> None:
        # TODO - there should be another component responsible for metadata creation and propagation - MetadataFactory
        command_id = str(uuid4())

        if tracing_metadata is None:
            tracing_metadata = TracingMetadata(
                correlation_id=str(uuid4()),
                causation_id=command_id
            )

        command_metadata = CommandMetadata(
            timestamp=datetime.datetime.now(datetime.UTC).isoformat(),
            command_id=command_id,
            command_type=command.__class__.__qualname__,
            correlation_id=tracing_metadata.correlation_id,
            causation_id=tracing_metadata.causation_id
        )
        command_message = CommandMessage(
            command=command,
            metadata=command_metadata
        )

        command_handler = command_handler_registry.get_command_handler(command_type=type(command))
        await command_handler(command_message)

    @staticmethod
    async def execute_query(query: Query) -> Any:
        # TODO - FUTURE - there should be query bus
        # TODO - query bus can provide query interceptors for validation and query modification
        query_handler = query_handler_registry.get_query_handler(type(query))
        result = await query_handler(query)
        return result

    async def initialize(self) -> None:
        # TODO - BUG - not safe to call twice, fixit

        self.register_command_handlers()
        self.register_query_handlers()
        self.register_aggregate_types()
        self.register_event_types()

        for envelope in self._envelopes:
            await self._init_envelope(envelope)

    async def rebuild_projection(self, name: str) -> None:
        # TODO - maybe it should be a part of some other component?
        for envelope in self._envelopes:
            conditions = (
                isinstance(envelope.event_processor, Projection),
                envelope.event_processor.event_processor_name == name
            )
            if all(conditions):
                break
        else:
            raise ValueError(
                f'Failed to rebuild projection "{name}": '
                f'no projection with name "{name}" found.'
            )

        if envelope.runner is not None:
            checkpoint_name = envelope.runner.get_checkpoint_name()
            projection = cast(Projection, envelope.event_processor)
            await envelope.runner.stop()
            await projection.drop()
            await envelope.runner.checkpoint_store.delete_checkpoint(name=checkpoint_name)
            await envelope.runner.subscribe(self.event_store)
            await envelope.runner.start()

    def register_aggregate_types(self) -> None:
        pass

    def register_command_handlers(self) -> None:
        pass

    def register_event_types(self) -> None:
        pass

    def register_query_handlers(self) -> None:
        pass

    async def shutdown(self) -> None:
        for envelope in self._envelopes:
            await self._shutdown_envelope(envelope)