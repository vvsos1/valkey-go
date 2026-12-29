package valkeyotel

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/valkey-io/valkey-go"
)

// semconvPreviewEnv selects the database semantic conventions to emit:
//   - unset: the telemetry valkeyotel has always emitted
//   - database: the current semantic conventions only
//   - database/dup: both
const semconvPreviewEnv = "OTEL_SEMCONV_STABILITY_PREVIEW"

const defaultPort = 6379

var (
	dbSystemName = semconv.DBSystemNameKey.String("valkey")

	// semconvHistogramBuckets are the boundaries recommended for db.client.operation.duration.
	semconvHistogramBuckets = []float64{
		.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10,
	}
)

type semconvMode uint8

const (
	semconvLegacy semconvMode = iota
	semconvPreview
	semconvDup
)

func (m semconvMode) legacy() bool  { return m != semconvPreview }
func (m semconvMode) preview() bool { return m != semconvLegacy }

func semconvModeFromEnv() semconvMode {
	mode := semconvLegacy
	for v := range strings.SplitSeq(os.Getenv(semconvPreviewEnv), ",") {
		switch strings.TrimSpace(v) {
		case "database/dup": // takes precedence over database
			return semconvDup
		case "database":
			mode = semconvPreview
		}
	}
	return mode
}

func (m semconvMode) systemAttrs() []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if m.legacy() {
		attrs = append(attrs, dbattr)
	}
	if m.preview() {
		attrs = append(attrs, dbSystemName)
	}
	return attrs
}

// endSpan records err on the span and ends it. A nil reply is not an error.
func (m semconvMode) endSpan(span trace.Span, err error) {
	if err != nil && !valkey.IsValkeyNil(err) {
		if m.preview() {
			span.SetAttributes(errorAttrs(err)...)
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else if !m.preview() { // the conventions require the status to be left unset on success
		span.SetStatus(codes.Ok, "")
	}
	span.End()
}

// operation describes a client call. The names differ between the conventions for pipelines.
type operation struct {
	legacyName  string
	previewName string
	count       int // number of commands; it is a batch unless count is 1
}

// semconvOpNameResolver names pipelines PIPELINE, or PIPELINE {command} if all commands are the same.
type semconvOpNameResolver struct {
	DefaultOpNameResolver
}

func (semconvOpNameResolver) MultiOpName(_ context.Context, cmds valkey.Commands) string {
	return pipelineName(len(cmds), func(i int) string { return cmds[i].Commands()[0] })
}

func (semconvOpNameResolver) MultiCacheableOpName(_ context.Context, cmds []valkey.CacheableTTL) string {
	return pipelineName(len(cmds), func(i int) string { return cmds[i].Cmd.Commands()[0] })
}

func pipelineName(n int, command func(i int) string) string {
	if n == 0 {
		return "PIPELINE"
	}
	first := command(0)
	if n == 1 {
		return first
	}
	for i := 1; i < n; i++ {
		if command(i) != first {
			return "PIPELINE"
		}
	}
	return "PIPELINE " + first
}

// semconvServer returns the server attributes for addr and the target to put in span names.
// The default port is omitted from both.
func semconvServer(addr string) (attrs []attribute.KeyValue, target string) {
	if host, p, err := net.SplitHostPort(addr); err == nil {
		if port, err := strconv.Atoi(p); err == nil {
			if port == defaultPort {
				return []attribute.KeyValue{semconv.ServerAddress(host)}, host
			}
			return []attribute.KeyValue{semconv.ServerAddress(host), semconv.ServerPort(port)}, addr
		}
	}
	return []attribute.KeyValue{semconv.ServerAddress(addr)}, addr
}

// errorAttrs describes a failed operation. For error replies, both attributes are the error prefix,
// such as WRONGTYPE. For other errors, error.type is the Go type of the error.
func errorAttrs(err error) []attribute.KeyValue {
	verr, ok := valkey.IsValkeyErr(err)
	if !ok {
		return []attribute.KeyValue{semconv.ErrorType(err)}
	}
	prefix, _, _ := strings.Cut(verr.Error(), " ")
	if !isErrorPrefix(prefix) {
		return []attribute.KeyValue{semconv.ErrorTypeOther}
	}
	return []attribute.KeyValue{semconv.DBResponseStatusCode(prefix), semconv.ErrorTypeKey.String(prefix)}
}

// isErrorPrefix rejects the free-form messages scripts can return, to keep the cardinality low.
func isErrorPrefix(s string) bool {
	for _, c := range s {
		if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return s != ""
}

// recordOperation records db.client.operation.duration. source is the db.cache.source, if any.
func (c *commandMetrics) recordOperation(ctx context.Context, op operation, startTime time.Time, source string, err error) {
	if !c.semconv.preview() {
		return
	}
	elapsed := time.Since(startTime).Seconds()

	attrs := make([]attribute.KeyValue, 0, 8+len(c.metricAttrs))
	attrs = append(attrs, dbSystemName, semconv.DBOperationName(op.previewName))
	attrs = append(attrs, c.serverAttrs...)
	if source != "" {
		attrs = append(attrs, cacheSource.String(source))
	}
	if err != nil && !valkey.IsValkeyNil(err) {
		attrs = append(attrs, errorAttrs(err)...)
	}
	attrs = append(attrs, c.metricAttrs...)
	if labeler, ok := ctx.Value(labelerContextKey).(*Labeler); ok {
		attrs = append(attrs, labeler.attrs...)
	}
	c.operationDuration.Record(ctx, elapsed, metric.WithAttributes(attrs...))
}
