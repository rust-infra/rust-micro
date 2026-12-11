# `.proto` generator comparison

Run the comparison from the repository root:

```bash
./tests/proto-interop/run.sh
```

The fixture compares `micro-build` descriptors with generated output from the
Go `protoc-gen-micro` v5.30.1 plugin. It includes two unary endpoints,
server-streaming, client-streaming, and bidirectional-streaming methods, plus
enum, map, optional, and oneof fields and a request/response message imported
from a different protobuf package. The script uses `$PROTOC`, a system
`protoc`, or the `protoc-bin-vendored` binary in that order; it does not depend
on `.vendor/`.

This verifies the listed fixture only; it is not complete coverage of all
protobuf features or streaming shapes.
