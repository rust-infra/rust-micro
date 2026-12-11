#!/usr/bin/env python3
"""Compare micro-build's descriptor with protoc-gen-micro output."""

import json
import re
import sys


def main() -> int:
    rust_path, go_path = sys.argv[1], sys.argv[2]
    descriptor = json.load(open(rust_path, encoding="utf-8"))
    with open(go_path, encoding="utf-8") as source_file:
        source = source_file.read()

    rust_methods = {}
    rust_streams = {}
    for service in descriptor["services"]:
        for method in service["methods"]:
            endpoint = method["endpoint"]
            if method["client_streaming"] or method["server_streaming"]:
                rust_streams[endpoint] = method
            else:
                rust_methods[endpoint] = method

    go_methods = {}
    go_streams = {}
    for service_name, body in re.findall(
        r"type\s+(\w+)Service\s+interface\s*\{(.*?)^\}", source, re.S | re.M
    ):
        for method_name, request, response in re.findall(
            r"^\s*(\w+)\(ctx context\.Context, in \*(?:\w+\.)?(\w+), opts \.\.\.client\.CallOption\)"
            r"\s*\(\*(?:\w+\.)?(\w+), error\)",
            body,
            re.M,
        ):
            go_methods[f"{service_name}.{method_name}"] = (request, response)
        for method_name, request, stream_type in re.findall(
            r"^\s*(\w+)\(ctx context\.Context(?:, in \*(?:\w+\.)?(\w+))?, "
            r"opts \.\.\.client\.CallOption\)\s*\((\w+_\w+Service), error\)",
            body,
            re.M,
        ):
            go_streams[f"{service_name}.{method_name}"] = (request, stream_type)

    go_stream_types = {}
    for stream_type, body in re.findall(
        r"type\s+(\w+Service)\s+interface\s*\{(.*?)^\}", source, re.S | re.M
    ):
        send = re.search(r"Send\(\*(?:\w+\.)?(\w+)\) error", body)
        recv = re.search(r"Recv\(\) \(\*(?:\w+\.)?(\w+), error\)", body)
        go_stream_types[stream_type] = (
            send.group(1) if send else None,
            recv.group(1) if recv else None,
        )

    rust_endpoints = set(rust_methods) | set(rust_streams)
    go_endpoints = set(go_methods) | set(go_streams)
    if rust_endpoints != go_endpoints:
        print("endpoint mismatch", sorted(rust_endpoints), sorted(go_endpoints))
        return 1
    for endpoint, method in rust_methods.items():
        request = method["input"].rsplit(".", 1)[-1]
        response = method["output"].rsplit(".", 1)[-1]
        if (request, response) != go_methods[endpoint]:
            print(
                f"type mismatch for {endpoint}: Rust=({request},{response}) "
                f"Go={go_methods[endpoint]}"
            )
            return 1
    if set(rust_streams) != set(go_streams):
        print("stream endpoint mismatch", sorted(rust_streams), sorted(go_streams))
        return 1
    for endpoint, method in rust_streams.items():
        request = method["input"].rsplit(".", 1)[-1]
        response = method["output"].rsplit(".", 1)[-1]
        go_request, stream_type = go_streams[endpoint]
        go_send, go_recv = go_stream_types.get(stream_type, (None, None))
        if not go_request:
            go_request = go_send
        if go_request != request:
            print(
                f"stream input mismatch for {endpoint}: Rust={request} Go={go_request}"
            )
            return 1
        if method["server_streaming"]:
            if go_recv is None or go_recv != response:
                print(
                    f"stream output mismatch for {endpoint}: "
                    f"Rust={response} Go={go_recv}"
                )
                return 1
        if method["client_streaming"] and go_send is None:
            print(f"Go stream {endpoint} does not expose a Send method")
            return 1
    print(
        f"matched {len(rust_methods)} unary and {len(rust_streams)} streaming endpoints "
        "against protoc-gen-micro"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
