# OpenTelemetry Tracing & Connection Metrics

Use `valkeyotel.NewClient` to create a client with OpenTelemetry Tracing and Connection Metrics enabled.
Builtin connection metrics are:
- `valkey_dial_attempt`: number of dial attempts
- `valkey_dial_success`: number of successful dials
- `valkey_dial_conns`: number of connections
- `valkey_dial_latency`: dial latency in seconds

Client side caching metrics:
- `valkey_do_cache_miss`: number of cache miss on client side
- `valkey_do_cache_hits`: number of cache hits on client side

These metrics can include additional labels using `Labeler` (see below).

Client side command metrics:
 - `valkey_command_duration_seconds`: histogram of command duration
 - `valkey_command_errors`: number of command errors

`valkey_command_duration_seconds` samples recorded by `DoCache`/`DoMultiCache` carry a
`db.cache.source` attribute saying where the response(s) came from: `local` (every
result was served from the client-side memory) or `remote` (at least one result needed
the server, including results with errors). An empty `DoMultiCache` call, as well as
plain `Do`/`DoMulti`/... calls, produce samples with no such attribute.

`valkeyotel.WithHistogramOption` sets the bucket boundaries, in seconds, of both latency histograms: `valkey_command_duration_seconds` and `valkey_dial_latency`.

```golang
package main

import (
    "context"
    "time"

    "github.com/valkey-io/valkey-go"
    "github.com/valkey-io/valkey-go/valkeyotel"
    "go.opentelemetry.io/otel/attribute"
)

func main() {
    client, err := valkeyotel.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
    if err != nil {
        panic(err)
    }
    defer client.Close()

    // Basic usage
    ctx := context.Background()
    client.DoCache(ctx, client.B().Get().Key("mykey").Cache(), time.Minute)

    // Add custom labels to cache metrics using Labeler
    // Check if labeler exists in context, create new context only if needed
    bookLabeler, ok := valkeyotel.LabelerFromContext(ctx)
    if !ok {
        ctx = valkeyotel.ContextWithLabeler(ctx, bookLabeler)
    }
    bookLabeler.Add(attribute.String("key_pattern", "book"))
    client.DoCache(ctx, client.B().Get().Key("book:123").Cache(), time.Minute)

    // Track with multiple attributes
    authorLabeler, ok := valkeyotel.LabelerFromContext(ctx)
    if !ok {
        ctx = valkeyotel.ContextWithLabeler(ctx, authorLabeler)
    }
    authorLabeler.Add(
        attribute.String("key_pattern", "author"),
        attribute.String("tenant", "acme"),
    )
    client.DoCache(ctx, client.B().Get().Key("author:456").Cache(), time.Minute)
}
```

## Semantic conventions preview

By default, the names above and the `db.system`, `db.statement` and `db.operation` span attributes are used.
Set the `OTEL_SEMCONV_STABILITY_PREVIEW` environment variable to follow the current [OpenTelemetry database semantic conventions](https://opentelemetry.io/docs/specs/semconv/db/) instead:

- `database`: emit the new conventions only
- `database/dup`: emit both. A span has only one name and status, and they follow the new conventions.

With the preview, `db.client.operation.duration` replaces `valkey_command_duration_seconds` and `valkey_command_errors`. Failed operations have an `error.type` attribute: the error prefix, such as `WRONGTYPE`, for error replies, and the Go error type for other errors.
Dial and client side caching metrics keep their names.

The preview is based on the [Redis conventions](https://opentelemetry.io/docs/specs/semconv/db/redis/), which are still in development, so it may change.

See [valkeyhook](../valkeyhook) if you want more customizations.

To send these metrics to Cloud Monitoring and the traces to Cloud Trace, see [valkeyotelgcp](../valkeyotelgcp).

Note: `valkeyotel.NewClient` is not supported on go1.18 and go1.19 builds. [Reference](https://github.com/redis/rueidis/issues/442#issuecomment-1886993707)