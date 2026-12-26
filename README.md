[![default](https://github.com/flowerinthenight/casbin-spanner-adapter/actions/workflows/default.yml/badge.svg)](https://github.com/flowerinthenight/casbin-spanner-adapter/actions/workflows/default.yml)

This library implements a [Casbin](https://casbin.org/) [adapter](https://casbin.org/docs/adapters) for [Cloud Spanner](https://cloud.google.com/spanner).

To install:

```sh
$ go get github.com/flowerinthenight/casbin-spanner-adapter/v2
```

Example usage:

```go
package main

import (
    "github.com/casbin/casbin/v2"
    spanneradapter "github.com/flowerinthenight/casbin-spanner-adapter/v2"
)

func main() {
    a, _ := spanneradapter.NewAdapter(
        "projects/{v}/instances/{v}/databases/{v}",
        spanneradapter.WithSkipDatabaseCreation(true),
    )
    defer a.Close()

    e, _ := casbin.NewEnforcer("rbac_model.conf", a)

    // Load stored policy from database.
    e.LoadPolicy()

    // Do permission checking.
    e.Enforce("alice", "data1", "write")

    // Do some mutations.
    e.AddPolicy("alice", "data2", "write")
    e.RemovePolicy("alice", "data1", "write")

    // Persist policy to database.
    e.SavePolicy()
}
```

## Options

- `WithTableName(name string)`: Sets the table name used to store policy rules (default: `casbin_rule`).
- `WithSkipDatabaseCreation(skip bool)`: Skips creating the database if it does not exist.
- `WithSkipTableCreation(skip bool)`: Skips creating the table if it does not exist.
- `WithDatabaseAdminClient(c *dbv1.DatabaseAdminClient)`: Uses a caller-provided Spanner database admin client. Caller-provided clients are not closed by `Close()`.
- `WithSpannerClient(c *spanner.Client)`: Uses a caller-provided Spanner client. Caller-provided clients are not closed by `Close()`.
- `WithLogger(l *log.Logger)`: Sets a custom logger. Defaults to logging to stdout with the `[casbin-spanner-adapter] ` prefix.

## Testing

Unit tests run without any external dependencies:

```sh
$ go test -v ./...
```

Integration tests run against the [Cloud Spanner Emulator](https://cloud.google.com/spanner/docs/emulator) when `SPANNER_EMULATOR_HOST` is set:

```sh
$ docker run --rm -p 9010:9010 gcr.io/cloud-spanner-emulator/emulator:latest
$ SPANNER_EMULATOR_HOST=localhost:9010 go test -v ./...
```
