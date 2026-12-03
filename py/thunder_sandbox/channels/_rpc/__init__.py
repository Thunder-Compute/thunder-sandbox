"""Generated gRPC code for the sandbox protocol (``proto/thunder_sandbox.proto``).

Generated; don't edit. After changing the proto, regenerate from the
repository root, then make the one generated import relative so it resolves
inside this package:

    uv run --with "grpcio-tools==1.66.*" python -m grpc_tools.protoc -I proto \\
        --python_out=DIR --pyi_out=DIR --grpc_python_out=DIR \\
        proto/thunder_sandbox.proto
    sed -i.bak 's/^import thunder_sandbox_pb2 as/from . import thunder_sandbox_pb2 as/' \\
        DIR/thunder_sandbox_pb2_grpc.py && rm DIR/thunder_sandbox_pb2_grpc.py.bak

where DIR is this directory. grpcio-tools 1.66 emits gencode for protobuf
5.27, which every later protobuf runtime (5, 6 and 7) loads; newer tools
would force every user onto the newest protobuf.
"""
