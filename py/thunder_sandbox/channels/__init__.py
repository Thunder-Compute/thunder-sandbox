"""Execution channels: the transports a sandbox's processes and files go through."""

from .channel import (
    SUPPORTED,
    ExecHandle,
    ExecutionChannel,
    Fixed,
    SupportTable,
    TunnelHandle,
    Unsupported,
    field_default,
    optional_fields,
)

__all__ = [
    "SUPPORTED",
    "ExecHandle",
    "ExecutionChannel",
    "Fixed",
    "SupportTable",
    "TunnelHandle",
    "Unsupported",
    "field_default",
    "optional_fields",
]
