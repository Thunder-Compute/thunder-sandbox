from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Stream(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    STREAM_UNSPECIFIED: _ClassVar[Stream]
    STREAM_STDOUT: _ClassVar[Stream]
    STREAM_STDERR: _ClassVar[Stream]

class ExitReason(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    EXIT_REASON_UNSPECIFIED: _ClassVar[ExitReason]
    EXIT_REASON_EXITED: _ClassVar[ExitReason]
    EXIT_REASON_TERMINATED: _ClassVar[ExitReason]
    EXIT_REASON_INTERRUPTED: _ClassVar[ExitReason]
    EXIT_REASON_TIMED_OUT: _ClassVar[ExitReason]
STREAM_UNSPECIFIED: Stream
STREAM_STDOUT: Stream
STREAM_STDERR: Stream
EXIT_REASON_UNSPECIFIED: ExitReason
EXIT_REASON_EXITED: ExitReason
EXIT_REASON_TERMINATED: ExitReason
EXIT_REASON_INTERRUPTED: ExitReason
EXIT_REASON_TIMED_OUT: ExitReason

class ProbeRequest(_message.Message):
    __slots__ = ("sandbox_id",)
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    def __init__(self, sandbox_id: _Optional[str] = ...) -> None: ...

class ProbeResponse(_message.Message):
    __slots__ = ("backend_rtt_sec", "server_time_sec", "serving", "load")
    BACKEND_RTT_SEC_FIELD_NUMBER: _ClassVar[int]
    SERVER_TIME_SEC_FIELD_NUMBER: _ClassVar[int]
    SERVING_FIELD_NUMBER: _ClassVar[int]
    LOAD_FIELD_NUMBER: _ClassVar[int]
    backend_rtt_sec: float
    server_time_sec: float
    serving: bool
    load: int
    def __init__(self, backend_rtt_sec: _Optional[float] = ..., server_time_sec: _Optional[float] = ..., serving: bool = ..., load: _Optional[int] = ...) -> None: ...

class ExecRequest(_message.Message):
    __slots__ = ("sandbox_id", "exec_id", "args", "workdir", "env", "user_id", "user_name", "group_id", "group_name", "umask", "pty", "capture_stdout", "capture_stderr", "retain", "timeout_sec", "grace_period_sec", "pty_rows", "pty_cols", "pty_term", "stdin")
    class EnvEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: bytes
        def __init__(self, key: _Optional[str] = ..., value: _Optional[bytes] = ...) -> None: ...
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    ARGS_FIELD_NUMBER: _ClassVar[int]
    WORKDIR_FIELD_NUMBER: _ClassVar[int]
    ENV_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    USER_NAME_FIELD_NUMBER: _ClassVar[int]
    GROUP_ID_FIELD_NUMBER: _ClassVar[int]
    GROUP_NAME_FIELD_NUMBER: _ClassVar[int]
    UMASK_FIELD_NUMBER: _ClassVar[int]
    PTY_FIELD_NUMBER: _ClassVar[int]
    CAPTURE_STDOUT_FIELD_NUMBER: _ClassVar[int]
    CAPTURE_STDERR_FIELD_NUMBER: _ClassVar[int]
    RETAIN_FIELD_NUMBER: _ClassVar[int]
    TIMEOUT_SEC_FIELD_NUMBER: _ClassVar[int]
    GRACE_PERIOD_SEC_FIELD_NUMBER: _ClassVar[int]
    PTY_ROWS_FIELD_NUMBER: _ClassVar[int]
    PTY_COLS_FIELD_NUMBER: _ClassVar[int]
    PTY_TERM_FIELD_NUMBER: _ClassVar[int]
    STDIN_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    args: _containers.RepeatedScalarFieldContainer[bytes]
    workdir: bytes
    env: _containers.ScalarMap[str, bytes]
    user_id: int
    user_name: str
    group_id: int
    group_name: str
    umask: int
    pty: bool
    capture_stdout: bool
    capture_stderr: bool
    retain: bool
    timeout_sec: float
    grace_period_sec: float
    pty_rows: int
    pty_cols: int
    pty_term: str
    stdin: bool
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ..., args: _Optional[_Iterable[bytes]] = ..., workdir: _Optional[bytes] = ..., env: _Optional[_Mapping[str, bytes]] = ..., user_id: _Optional[int] = ..., user_name: _Optional[str] = ..., group_id: _Optional[int] = ..., group_name: _Optional[str] = ..., umask: _Optional[int] = ..., pty: bool = ..., capture_stdout: bool = ..., capture_stderr: bool = ..., retain: bool = ..., timeout_sec: _Optional[float] = ..., grace_period_sec: _Optional[float] = ..., pty_rows: _Optional[int] = ..., pty_cols: _Optional[int] = ..., pty_term: _Optional[str] = ..., stdin: bool = ...) -> None: ...

class OutputRequest(_message.Message):
    __slots__ = ("sandbox_id", "exec_id", "stream", "offset")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    STREAM_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    stream: Stream
    offset: int
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ..., stream: _Optional[_Union[Stream, str]] = ..., offset: _Optional[int] = ...) -> None: ...

class OutputChunk(_message.Message):
    __slots__ = ("exec_id", "stream", "offset", "data", "eof")
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    STREAM_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    EOF_FIELD_NUMBER: _ClassVar[int]
    exec_id: str
    stream: Stream
    offset: int
    data: bytes
    eof: bool
    def __init__(self, exec_id: _Optional[str] = ..., stream: _Optional[_Union[Stream, str]] = ..., offset: _Optional[int] = ..., data: _Optional[bytes] = ..., eof: bool = ...) -> None: ...

class InputChunk(_message.Message):
    __slots__ = ("sandbox_id", "exec_id", "offset", "data", "eof")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    EOF_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    offset: int
    data: bytes
    eof: bool
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ..., offset: _Optional[int] = ..., data: _Optional[bytes] = ..., eof: bool = ...) -> None: ...

class InputResponse(_message.Message):
    __slots__ = ("exec_id", "offset", "closed")
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    CLOSED_FIELD_NUMBER: _ClassVar[int]
    exec_id: str
    offset: int
    closed: bool
    def __init__(self, exec_id: _Optional[str] = ..., offset: _Optional[int] = ..., closed: bool = ...) -> None: ...

class ResizeRequest(_message.Message):
    __slots__ = ("sandbox_id", "exec_id", "rows", "cols")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    ROWS_FIELD_NUMBER: _ClassVar[int]
    COLS_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    rows: int
    cols: int
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ..., rows: _Optional[int] = ..., cols: _Optional[int] = ...) -> None: ...

class ResizeResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class StatusRequest(_message.Message):
    __slots__ = ("sandbox_id", "exec_id")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ...) -> None: ...

class TerminateRequest(_message.Message):
    __slots__ = ("sandbox_id", "exec_id", "grace_period_sec")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    GRACE_PERIOD_SEC_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    grace_period_sec: float
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ..., grace_period_sec: _Optional[float] = ...) -> None: ...

class CleanupRequest(_message.Message):
    __slots__ = ("sandbox_id", "exec_id")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    exec_id: str
    def __init__(self, sandbox_id: _Optional[str] = ..., exec_id: _Optional[str] = ...) -> None: ...

class CleanupResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ExecStatus(_message.Message):
    __slots__ = ("exec_id", "state", "reason", "returncode")
    class State(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        STATE_UNSPECIFIED: _ClassVar[ExecStatus.State]
        STATE_STARTING: _ClassVar[ExecStatus.State]
        STATE_RUNNING: _ClassVar[ExecStatus.State]
        STATE_ENDED: _ClassVar[ExecStatus.State]
    STATE_UNSPECIFIED: ExecStatus.State
    STATE_STARTING: ExecStatus.State
    STATE_RUNNING: ExecStatus.State
    STATE_ENDED: ExecStatus.State
    EXEC_ID_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    RETURNCODE_FIELD_NUMBER: _ClassVar[int]
    exec_id: str
    state: ExecStatus.State
    reason: ExitReason
    returncode: int
    def __init__(self, exec_id: _Optional[str] = ..., state: _Optional[_Union[ExecStatus.State, str]] = ..., reason: _Optional[_Union[ExitReason, str]] = ..., returncode: _Optional[int] = ...) -> None: ...

class UploadRequest(_message.Message):
    __slots__ = ("sandbox_id", "transfer_id", "destination", "contents_only", "name", "user_id", "user_name", "group_id", "group_name", "size")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    TRANSFER_ID_FIELD_NUMBER: _ClassVar[int]
    DESTINATION_FIELD_NUMBER: _ClassVar[int]
    CONTENTS_ONLY_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    USER_NAME_FIELD_NUMBER: _ClassVar[int]
    GROUP_ID_FIELD_NUMBER: _ClassVar[int]
    GROUP_NAME_FIELD_NUMBER: _ClassVar[int]
    SIZE_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    transfer_id: str
    destination: bytes
    contents_only: bool
    name: bytes
    user_id: int
    user_name: str
    group_id: int
    group_name: str
    size: int
    def __init__(self, sandbox_id: _Optional[str] = ..., transfer_id: _Optional[str] = ..., destination: _Optional[bytes] = ..., contents_only: bool = ..., name: _Optional[bytes] = ..., user_id: _Optional[int] = ..., user_name: _Optional[str] = ..., group_id: _Optional[int] = ..., group_name: _Optional[str] = ..., size: _Optional[int] = ...) -> None: ...

class UploadMessage(_message.Message):
    __slots__ = ("request", "chunk")
    REQUEST_FIELD_NUMBER: _ClassVar[int]
    CHUNK_FIELD_NUMBER: _ClassVar[int]
    request: UploadRequest
    chunk: TransferChunk
    def __init__(self, request: _Optional[_Union[UploadRequest, _Mapping]] = ..., chunk: _Optional[_Union[TransferChunk, _Mapping]] = ...) -> None: ...

class UploadResponse(_message.Message):
    __slots__ = ("transfer_id", "offset", "done", "path")
    TRANSFER_ID_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DONE_FIELD_NUMBER: _ClassVar[int]
    PATH_FIELD_NUMBER: _ClassVar[int]
    transfer_id: str
    offset: int
    done: bool
    path: bytes
    def __init__(self, transfer_id: _Optional[str] = ..., offset: _Optional[int] = ..., done: bool = ..., path: _Optional[bytes] = ...) -> None: ...

class DownloadRequest(_message.Message):
    __slots__ = ("sandbox_id", "transfer_id", "source", "contents_only", "offset")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    TRANSFER_ID_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    CONTENTS_ONLY_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    transfer_id: str
    source: bytes
    contents_only: bool
    offset: int
    def __init__(self, sandbox_id: _Optional[str] = ..., transfer_id: _Optional[str] = ..., source: _Optional[bytes] = ..., contents_only: bool = ..., offset: _Optional[int] = ...) -> None: ...

class TransferChunk(_message.Message):
    __slots__ = ("sandbox_id", "transfer_id", "offset", "data", "eof", "size")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    TRANSFER_ID_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    EOF_FIELD_NUMBER: _ClassVar[int]
    SIZE_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    transfer_id: str
    offset: int
    data: bytes
    eof: bool
    size: int
    def __init__(self, sandbox_id: _Optional[str] = ..., transfer_id: _Optional[str] = ..., offset: _Optional[int] = ..., data: _Optional[bytes] = ..., eof: bool = ..., size: _Optional[int] = ...) -> None: ...

class MetricsRequest(_message.Message):
    __slots__ = ("sandbox_id",)
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    def __init__(self, sandbox_id: _Optional[str] = ...) -> None: ...

class MetricsResponse(_message.Message):
    __slots__ = ("boot_id", "sampled_at_sec", "cpu", "memory", "disk", "network", "gpus")
    BOOT_ID_FIELD_NUMBER: _ClassVar[int]
    SAMPLED_AT_SEC_FIELD_NUMBER: _ClassVar[int]
    CPU_FIELD_NUMBER: _ClassVar[int]
    MEMORY_FIELD_NUMBER: _ClassVar[int]
    DISK_FIELD_NUMBER: _ClassVar[int]
    NETWORK_FIELD_NUMBER: _ClassVar[int]
    GPUS_FIELD_NUMBER: _ClassVar[int]
    boot_id: str
    sampled_at_sec: float
    cpu: CpuMetrics
    memory: MemoryMetrics
    disk: DiskMetrics
    network: NetworkMetrics
    gpus: _containers.RepeatedCompositeFieldContainer[GpuMetrics]
    def __init__(self, boot_id: _Optional[str] = ..., sampled_at_sec: _Optional[float] = ..., cpu: _Optional[_Union[CpuMetrics, _Mapping]] = ..., memory: _Optional[_Union[MemoryMetrics, _Mapping]] = ..., disk: _Optional[_Union[DiskMetrics, _Mapping]] = ..., network: _Optional[_Union[NetworkMetrics, _Mapping]] = ..., gpus: _Optional[_Iterable[_Union[GpuMetrics, _Mapping]]] = ...) -> None: ...

class CpuMetrics(_message.Message):
    __slots__ = ("usage_sec", "limit_cores")
    USAGE_SEC_FIELD_NUMBER: _ClassVar[int]
    LIMIT_CORES_FIELD_NUMBER: _ClassVar[int]
    usage_sec: float
    limit_cores: float
    def __init__(self, usage_sec: _Optional[float] = ..., limit_cores: _Optional[float] = ...) -> None: ...

class MemoryMetrics(_message.Message):
    __slots__ = ("used_bytes", "cache_bytes", "limit_bytes", "oom_kills")
    USED_BYTES_FIELD_NUMBER: _ClassVar[int]
    CACHE_BYTES_FIELD_NUMBER: _ClassVar[int]
    LIMIT_BYTES_FIELD_NUMBER: _ClassVar[int]
    OOM_KILLS_FIELD_NUMBER: _ClassVar[int]
    used_bytes: int
    cache_bytes: int
    limit_bytes: int
    oom_kills: int
    def __init__(self, used_bytes: _Optional[int] = ..., cache_bytes: _Optional[int] = ..., limit_bytes: _Optional[int] = ..., oom_kills: _Optional[int] = ...) -> None: ...

class DiskMetrics(_message.Message):
    __slots__ = ("used_bytes", "limit_bytes", "read_bytes", "write_bytes", "inodes_used", "inodes_limit")
    USED_BYTES_FIELD_NUMBER: _ClassVar[int]
    LIMIT_BYTES_FIELD_NUMBER: _ClassVar[int]
    READ_BYTES_FIELD_NUMBER: _ClassVar[int]
    WRITE_BYTES_FIELD_NUMBER: _ClassVar[int]
    INODES_USED_FIELD_NUMBER: _ClassVar[int]
    INODES_LIMIT_FIELD_NUMBER: _ClassVar[int]
    used_bytes: int
    limit_bytes: int
    read_bytes: int
    write_bytes: int
    inodes_used: int
    inodes_limit: int
    def __init__(self, used_bytes: _Optional[int] = ..., limit_bytes: _Optional[int] = ..., read_bytes: _Optional[int] = ..., write_bytes: _Optional[int] = ..., inodes_used: _Optional[int] = ..., inodes_limit: _Optional[int] = ...) -> None: ...

class NetworkMetrics(_message.Message):
    __slots__ = ("rx_bytes", "tx_bytes", "rx_packets", "tx_packets")
    RX_BYTES_FIELD_NUMBER: _ClassVar[int]
    TX_BYTES_FIELD_NUMBER: _ClassVar[int]
    RX_PACKETS_FIELD_NUMBER: _ClassVar[int]
    TX_PACKETS_FIELD_NUMBER: _ClassVar[int]
    rx_bytes: int
    tx_bytes: int
    rx_packets: int
    tx_packets: int
    def __init__(self, rx_bytes: _Optional[int] = ..., tx_bytes: _Optional[int] = ..., rx_packets: _Optional[int] = ..., tx_packets: _Optional[int] = ...) -> None: ...

class GpuMetrics(_message.Message):
    __slots__ = ("index", "utilization_percent", "memory_used_bytes", "memory_total_bytes", "memory_utilization_percent")
    INDEX_FIELD_NUMBER: _ClassVar[int]
    UTILIZATION_PERCENT_FIELD_NUMBER: _ClassVar[int]
    MEMORY_USED_BYTES_FIELD_NUMBER: _ClassVar[int]
    MEMORY_TOTAL_BYTES_FIELD_NUMBER: _ClassVar[int]
    MEMORY_UTILIZATION_PERCENT_FIELD_NUMBER: _ClassVar[int]
    index: int
    utilization_percent: float
    memory_used_bytes: int
    memory_total_bytes: int
    memory_utilization_percent: float
    def __init__(self, index: _Optional[int] = ..., utilization_percent: _Optional[float] = ..., memory_used_bytes: _Optional[int] = ..., memory_total_bytes: _Optional[int] = ..., memory_utilization_percent: _Optional[float] = ...) -> None: ...

class TunnelRequest(_message.Message):
    __slots__ = ("sandbox_id", "tunnel_id", "port", "received")
    SANDBOX_ID_FIELD_NUMBER: _ClassVar[int]
    TUNNEL_ID_FIELD_NUMBER: _ClassVar[int]
    PORT_FIELD_NUMBER: _ClassVar[int]
    RECEIVED_FIELD_NUMBER: _ClassVar[int]
    sandbox_id: str
    tunnel_id: str
    port: int
    received: int
    def __init__(self, sandbox_id: _Optional[str] = ..., tunnel_id: _Optional[str] = ..., port: _Optional[int] = ..., received: _Optional[int] = ...) -> None: ...

class TunnelMessage(_message.Message):
    __slots__ = ("request", "segment")
    REQUEST_FIELD_NUMBER: _ClassVar[int]
    SEGMENT_FIELD_NUMBER: _ClassVar[int]
    request: TunnelRequest
    segment: TunnelSegment
    def __init__(self, request: _Optional[_Union[TunnelRequest, _Mapping]] = ..., segment: _Optional[_Union[TunnelSegment, _Mapping]] = ...) -> None: ...

class TunnelSegment(_message.Message):
    __slots__ = ("data", "ack", "reset")
    DATA_FIELD_NUMBER: _ClassVar[int]
    ACK_FIELD_NUMBER: _ClassVar[int]
    RESET_FIELD_NUMBER: _ClassVar[int]
    data: TunnelData
    ack: TunnelAck
    reset: TunnelReset
    def __init__(self, data: _Optional[_Union[TunnelData, _Mapping]] = ..., ack: _Optional[_Union[TunnelAck, _Mapping]] = ..., reset: _Optional[_Union[TunnelReset, _Mapping]] = ...) -> None: ...

class TunnelData(_message.Message):
    __slots__ = ("offset", "data", "eof")
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    EOF_FIELD_NUMBER: _ClassVar[int]
    offset: int
    data: bytes
    eof: bool
    def __init__(self, offset: _Optional[int] = ..., data: _Optional[bytes] = ..., eof: bool = ...) -> None: ...

class TunnelAck(_message.Message):
    __slots__ = ("offset", "eof")
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    EOF_FIELD_NUMBER: _ClassVar[int]
    offset: int
    eof: bool
    def __init__(self, offset: _Optional[int] = ..., eof: bool = ...) -> None: ...

class TunnelReset(_message.Message):
    __slots__ = ("code",)
    class Code(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        CODE_UNSPECIFIED: _ClassVar[TunnelReset.Code]
        PORT_REFUSED: _ClassVar[TunnelReset.Code]
        CLOSED: _ClassVar[TunnelReset.Code]
        CONNECTION_FAILED: _ClassVar[TunnelReset.Code]
        LOST: _ClassVar[TunnelReset.Code]
    CODE_UNSPECIFIED: TunnelReset.Code
    PORT_REFUSED: TunnelReset.Code
    CLOSED: TunnelReset.Code
    CONNECTION_FAILED: TunnelReset.Code
    LOST: TunnelReset.Code
    CODE_FIELD_NUMBER: _ClassVar[int]
    code: TunnelReset.Code
    def __init__(self, code: _Optional[_Union[TunnelReset.Code, str]] = ...) -> None: ...
