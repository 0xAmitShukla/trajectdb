# TrajectDB Go SDK

Use [Go 1.22 or later](https://github.com/future-agi/trajectdb/blob/main/sdk/go/go.mod).
In your application's Go module, add the SDK. Replace `<ref>` with a commit
hash, `main` or a module version. Go reads versions of a module in a
subdirectory from tags prefixed with `sdk/go/`, so a repository tag such as
`v1.12.0` alone does not name a version of this module. A commit hash or a
branch resolves to a pseudo-version.

<!-- illustrative -->
```bash
go get github.com/future-agi/trajectdb/sdk/go@<ref>
```

To build against a local checkout instead, run
`go mod edit -require=github.com/future-agi/trajectdb/sdk/go@v0.0.0` and
`go mod edit -replace=github.com/future-agi/trajectdb/sdk/go=<checkout>/sdk/go`
in your module, where `<checkout>` is the path to this repository.

Set `TRAJECTDB_URL` to your server and `TRAJECTDB_API_KEY` to a read key.
Use HTTPS outside an isolated local demo. The client sends a bearer token.
Save the following as `main.go` and run `go run main.go`.

<!-- test -->
```go
package main

import (
    "context"
    "fmt"
    "log"
    "os"

    tdb "github.com/future-agi/trajectdb/sdk/go"
)

func main() {
    db, err := tdb.NewClient(tdb.ClientConfig{
        BaseURL: os.Getenv("TRAJECTDB_URL"),
        APIKey: os.Getenv("TRAJECTDB_API_KEY"),
    })
    if err != nil {
        log.Fatal(err)
    }
    result, err := db.Query(context.Background(), "SELECT count(*) AS n FROM spans")
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println(result.Rows[0]["n"])
}
```

`result.Values` holds every row in column order. `result.Rows` keys rows by column
label and is nil when a label repeats, for example `SELECT a.id, b.id` from a join.
Read `result.Values` for such queries, or give the columns distinct aliases.

| Method | Endpoint | Required access |
| --- | --- | --- |
| `Query` with SELECT | POST /api/v1/query | Read on referenced tables |
| `IngestSpan` | POST /api/v1/spans | Write on spans |
| `IngestSpans` | POST /api/v1/spans/batch | Write on spans |

This package is an HTTP client. To embed the database with cgo, build a
matching native library using `cargo build --locked --release --lib`, link
against [the C API](https://github.com/future-agi/trajectdb/blob/main/include/trajectdb.h)
and check save and close errors.
