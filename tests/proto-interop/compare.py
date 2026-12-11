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
        r"type\s+(\w+)Service\s+interface\s*\{(.*?)\}", source, re.S
    ):
        for method_name, request, response in re.findall(
            r"^\s*(\w+)\(ctx context\.Context, in \*(?:\w+\.)?(\w+), opts \.\.\.client\.CallOption\)"
            r"\s*\(\*(?:\w+\.)?(\w+), error\)",
            body,
            re.M,
        ):
            go_methods[f"{service_name}.{method_name}"] = (request, response)
        for method_name, request in re.findall(
            r"^\s*(\w+)\(ctx context\.Context, in \*(?:\w+\.)?(\w+), opts \.\.\.client\.CallOption\)"
            r"\s*\(\w+_\w+Service, error\)",
            body,
            re.M,
        ):
            go_streams[f"{service_name}.{method_name}"] = request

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
        if request != go_streams[endpoint]:
            print(
                f"stream input mismatch for {endpoint}: "
                f"Rust={request} Go={go_streams[endpoint]}"
            )
            return 1
    print(
        f"matched {len(rust_methods)} unary and {len(rust_streams)} streaming endpoints "
        "against protoc-gen-micro"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
