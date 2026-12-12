"""Wire identities shared by runtime-owned treatment and evaluation controls."""

from ..v2 import BlobRef, ComponentRef, ImplementationRef, Payload, SchemaRef

NOOP_SCHEMA = SchemaRef(namespace="continuum.execution", name="noop", version=1)
NOOP_ACTION = Payload(kind="action", schema_ref=NOOP_SCHEMA, json_text="{}")
NOOP_OBSERVATION = Payload(kind="observation", schema_ref=NOOP_SCHEMA, json_text="{}")
_FROZEN_SCHEMA = SchemaRef(namespace="continuum.execution", name="frozen-state", version=1)


def terminal_reference(frozen: BlobRef, domain: ImplementationRef) -> ComponentRef:
    return ComponentRef(
        component_id="terminal",
        schema_ref=_FROZEN_SCHEMA,
        artifact=frozen,
        backend_fingerprint=domain.configuration_digest,
    )
