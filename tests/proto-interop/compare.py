#!/usr/bin/env python3
"""Compare micro-build's descriptor with protoc-gen-micro output."""

import json
import re
import sys


def main() -> int:
    rust_path, go_path = sys.argv[1], sys.argv[2]
    descriptor = json.load(open(rust_path, encoding="utf-8"))
    source = open(go_path, encoding="utf-8").read()

    rust_methods = {}
    for service in descriptor["services"]:
        for method in service["methods"]:
            rust_methods[method["endpoint"]] = method

    go_methods = {}
    for service_name, body in re.findall(
        r"type\s+(\w+)Service\s+interface\s*\{(.*?)\}", source, re.S
    ):
        for method_name, request, response in re.findall(
            r"^\s*(\w+)\(ctx context\.Context, in \*(\w+), opts \.\.\.client\.CallOption\)"
            r"\s*\(\*(\w+), error\)",
            body,
            re.M,
        ):
            go_methods[f"{service_name}.{method_name}"] = (request, response)

    if set(rust_methods) != set(go_methods):
        print("endpoint mismatch", sorted(rust_methods), sorted(go_methods))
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
    print(f"matched {len(rust_methods)} endpoints against protoc-gen-micro")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
