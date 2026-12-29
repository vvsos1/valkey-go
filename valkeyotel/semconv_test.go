package valkeyotel

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/valkey-io/valkey-go"
)

func TestSemconvModeFromEnv(t *testing.T) {
	for value, want := range map[string]semconvMode{
		"":                        semconvLegacy,
		"messaging":               semconvLegacy,
		"database":                semconvPreview,
		"messaging, database":     semconvPreview,
		"database/dup":            semconvDup,
		"database,database/dup":   semconvDup,
		"database/dup , database": semconvDup,
	} {
		t.Setenv(semconvPreviewEnv, value)
		if got := semconvModeFromEnv(); got != want {
			t.Errorf("%q: got %v, want %v", value, got, want)
		}
	}
}

func TestSemconvServer(t *testing.T) {
	for addr, want := range map[string]struct {
		target string
		attrs  []attribute.KeyValue
	}{
		"db.example.com:6379": {"db.example.com", []attribute.KeyValue{attribute.String("server.address", "db.example.com")}},
		"db.example.com:6380": {"db.example.com:6380", []attribute.KeyValue{attribute.String("server.address", "db.example.com"), attribute.Int("server.port", 6380)}},
		"[::1]:6380":          {"[::1]:6380", []attribute.KeyValue{attribute.String("server.address", "::1"), attribute.Int("server.port", 6380)}},
		"/tmp/valkey.sock":    {"/tmp/valkey.sock", []attribute.KeyValue{attribute.String("server.address", "/tmp/valkey.sock")}},
	} {
		attrs, target := semconvServer(addr)
		if target != want.target || !slices.Equal(attrs, want.attrs) {
			t.Errorf("%s: got %q %v, want %q %v", addr, target, attrs, want.target, want.attrs)
		}
	}
}

func TestIsErrorPrefix(t *testing.T) {
	for s, want := range map[string]bool{"ERR": true, "WRONGTYPE": true, "": false, "user": false, "Err:": false} {
		if got := isErrorPrefix(s); got != want {
			t.Errorf("%q: got %v, want %v", s, got, want)
		}
	}
}

type semconvRun struct {
	client valkey.Client
	spans  *tracetest.InMemoryExporter
	reader *metric.ManualReader
}

func newSemconvRun(t *testing.T, env string, opts ...Option) semconvRun {
	t.Helper()
	t.Setenv(semconvPreviewEnv, env)
	r := semconvRun{spans: tracetest.NewInMemoryExporter(), reader: metric.NewManualReader()}
	client, err := NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}}, append([]Option{
		WithTracerProvider(trace.NewTracerProvider(trace.WithSyncer(r.spans))),
		WithMeterProvider(metric.NewMeterProvider(metric.WithReader(r.reader))),
	}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	r.client = client
	r.spans.Reset()
	return r
}

func (r semconvRun) lastSpan(t *testing.T) (tracetest.SpanStub, attribute.Set) {
	t.Helper()
	spans := r.spans.GetSpans()
	if len(spans) == 0 {
		t.Fatal("no spans")
	}
	s := spans[len(spans)-1]
	return s, attribute.NewSet(s.Attributes...)
}

func (r semconvRun) metrics(t *testing.T) metricdata.ResourceMetrics {
	t.Helper()
	var m metricdata.ResourceMetrics
	if err := r.reader.Collect(context.Background(), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func checkAttrs(t *testing.T, set attribute.Set, want []attribute.KeyValue, absent ...attribute.Key) {
	t.Helper()
	for _, kv := range want {
		if v, ok := set.Value(kv.Key); !ok || v != kv.Value {
			t.Errorf("%s: got %v, want %v", kv.Key, v.Emit(), kv.Value.Emit())
		}
	}
	for _, k := range absent {
		if v, ok := set.Value(k); ok {
			t.Errorf("unexpected %s=%v", k, v.Emit())
		}
	}
}

func TestSemconvPreviewSpans(t *testing.T) {
	ctx := context.Background()
	r := newSemconvRun(t, "database", WithDBStatement(func(cmd []string) string { return cmd[0] + " ?" }))
	b := r.client.B()

	r.client.Do(ctx, b.Set().Key("semconv:1").Value("v").Build())
	s, set := r.lastSpan(t)
	if s.Name != "SET 127.0.0.1" || s.Status.Code != codes.Unset {
		t.Errorf("got name %q, status %v", s.Name, s.Status.Code)
	}
	checkAttrs(t, set, []attribute.KeyValue{
		attribute.String("db.system.name", "valkey"),
		attribute.String("db.operation.name", "SET"),
		attribute.String("db.query.text", "SET ?"),
		attribute.String("server.address", "127.0.0.1"),
	}, "db.system", "db.operation", "db.statement", "server.port", "db.operation.batch.size", "error.type")

	r.client.Do(ctx, b.Lpop().Key("semconv:1").Build())
	s, set = r.lastSpan(t)
	if s.Status.Code != codes.Error {
		t.Errorf("got status %v", s.Status.Code)
	}
	checkAttrs(t, set, []attribute.KeyValue{
		attribute.String("error.type", "WRONGTYPE"),
		attribute.String("db.response.status_code", "WRONGTYPE"),
	})

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	r.client.Do(canceled, b.Get().Key("semconv:1").Build())
	_, set = r.lastSpan(t)
	checkAttrs(t, set, []attribute.KeyValue{attribute.String("error.type", "*errors.errorString")}, "db.response.status_code")

	get := func() valkey.Completed { return b.Get().Key("semconv:missing").Build() }
	for _, tc := range []struct {
		cmds []valkey.Completed
		name string
		size int
	}{
		{[]valkey.Completed{get(), get()}, "PIPELINE GET", 2},
		{[]valkey.Completed{get(), b.Ping().Build(), get()}, "PIPELINE", 3},
		{[]valkey.Completed{get()}, "GET", 1},
	} {
		r.client.DoMulti(ctx, tc.cmds...)
		s, set = r.lastSpan(t)
		if s.Name != tc.name+" 127.0.0.1" || s.Status.Code != codes.Unset {
			t.Errorf("got name %q, status %v, want %q", s.Name, s.Status.Code, tc.name)
		}
		checkAttrs(t, set, []attribute.KeyValue{attribute.String("db.operation.name", tc.name)}, "error.type")
		if tc.size > 1 {
			checkAttrs(t, set, []attribute.KeyValue{attribute.Int("db.operation.batch.size", tc.size)})
		} else {
			checkAttrs(t, set, nil, "db.operation.batch.size")
		}
	}

	r.client.DoMultiCache(ctx, valkey.CT(b.Get().Key("semconv:1").Cache(), time.Minute), valkey.CT(b.Get().Key("semconv:2").Cache(), time.Minute))
	if s, _ = r.lastSpan(t); s.Name != "PIPELINE GET 127.0.0.1" {
		t.Errorf("got name %q", s.Name)
	}

	if err := r.client.Dedicated(func(c valkey.DedicatedClient) error {
		return c.Do(ctx, c.B().Ping().Build()).Error()
	}); err != nil {
		t.Fatal(err)
	}
	if s, _ = r.lastSpan(t); s.Name != "PING 127.0.0.1" {
		t.Errorf("got name %q", s.Name)
	}
}

func TestSemconvPreviewCustomNames(t *testing.T) {
	r := newSemconvRun(t, "database",
		WithOpNameResolver(&DefaultOpNameResolver{}),
		WithSpanNameFormatter(func(_ context.Context, op string) string { return "valkey " + op }))
	r.client.DoMulti(context.Background(), r.client.B().Ping().Build(), r.client.B().Dbsize().Build())
	s, set := r.lastSpan(t)
	if s.Name != "valkey PING DBSIZE" {
		t.Errorf("got name %q", s.Name)
	}
	checkAttrs(t, set, []attribute.KeyValue{attribute.String("db.operation.name", "PING DBSIZE")})
}

func TestSemconvPreviewDup(t *testing.T) {
	r := newSemconvRun(t, "database/dup")
	r.client.DoMulti(context.Background(), r.client.B().Ping().Build(), r.client.B().Dbsize().Build())
	s, set := r.lastSpan(t)
	if s.Name != "PIPELINE 127.0.0.1" {
		t.Errorf("got name %q", s.Name)
	}
	checkAttrs(t, set, []attribute.KeyValue{
		attribute.String("db.system", "valkey"),
		attribute.String("db.system.name", "valkey"),
		attribute.String("db.operation", "PING DBSIZE"),
		attribute.String("db.operation.name", "PIPELINE"),
		attribute.Int("server.port", 6379),
	})
	m := r.metrics(t)
	for _, name := range []string{"valkey_command_duration_seconds", "db.client.operation.duration"} {
		if findMetric(m, name) == nil {
			t.Errorf("%s not found", name)
		}
	}
}

func TestSemconvPreviewMetrics(t *testing.T) {
	ctx := context.Background()
	r := newSemconvRun(t, "database", MetricAttrs(attribute.String("app", "test")))
	labeler := &Labeler{}
	labeler.Add(attribute.String("key_pattern", "semconv"))
	r.client.Do(ctx, r.client.B().Set().Key("semconv:3").Value("v").Build())
	r.client.Do(ContextWithLabeler(ctx, labeler), r.client.B().Lpop().Key("semconv:3").Build())
	r.client.DoCache(ctx, r.client.B().Get().Key("semconv:3").Cache(), time.Minute)

	m := r.metrics(t)
	for _, name := range []string{"valkey_command_duration_seconds", "valkey_command_errors"} {
		if findMetric(m, name) != nil {
			t.Errorf("unexpected %s", name)
		}
	}
	if findMetric(m, "valkey_do_cache_miss") == nil {
		t.Error("valkey_do_cache_miss not found")
	}
	h, ok := findMetric(m, "db.client.operation.duration").(metricdata.Histogram[float64])
	if !ok || len(h.DataPoints) != 3 {
		t.Fatalf("unexpected db.client.operation.duration: %+v", h)
	}
	for _, dp := range h.DataPoints {
		if !slices.Equal(dp.Bounds, semconvHistogramBuckets) {
			t.Errorf("got bounds %v", dp.Bounds)
		}
		checkAttrs(t, dp.Attributes, []attribute.KeyValue{
			attribute.String("db.system.name", "valkey"),
			attribute.String("server.address", "127.0.0.1"),
			attribute.String("app", "test"),
		}, "operation")
		op, _ := dp.Attributes.Value("db.operation.name")
		switch op.AsString() {
		case "SET":
			checkAttrs(t, dp.Attributes, nil, "error.type", "db.cache.source")
		case "LPOP":
			checkAttrs(t, dp.Attributes, []attribute.KeyValue{
				attribute.String("error.type", "WRONGTYPE"),
				attribute.String("db.response.status_code", "WRONGTYPE"),
				attribute.String("key_pattern", "semconv"),
			})
		case "GET":
			checkAttrs(t, dp.Attributes, []attribute.KeyValue{attribute.String("db.cache.source", "remote")}, "error.type")
		default:
			t.Errorf("unexpected operation %q", op.AsString())
		}
	}
}

func TestSemconvPreviewDialError(t *testing.T) {
	t.Setenv(semconvPreviewEnv, "database")
	exp := tracetest.NewInMemoryExporter()
	_, err := NewClient(valkey.ClientOption{
		InitAddress: []string{"127.0.0.1:6379"},
		DialFn: func(string, *net.Dialer, *tls.Config) (net.Conn, error) {
			return nil, errors.New("dial failed")
		},
	}, WithTracerProvider(trace.NewTracerProvider(trace.WithSyncer(exp))))
	if err == nil || !strings.Contains(err.Error(), "dial failed") {
		t.Fatalf("got %v", err)
	}
	s := exp.GetSpans()[0]
	if s.Status.Code != codes.Error {
		t.Errorf("got status %v", s.Status.Code)
	}
	checkAttrs(t, attribute.NewSet(s.Attributes...), []attribute.KeyValue{
		attribute.String("db.system.name", "valkey"),
		attribute.String("error.type", "*errors.errorString"),
	}, "db.system")
}

// The name given to db.operation must not change by default.
func TestLegacyFormattedOperation(t *testing.T) {
	r := newSemconvRun(t, "", WithSpanNameFormatter(func(_ context.Context, op string) string { return "valkey " + op }))
	r.client.Do(context.Background(), r.client.B().Ping().Build())
	s, set := r.lastSpan(t)
	if s.Name != "valkey PING" || s.Status.Code != codes.Ok {
		t.Errorf("got name %q, status %v", s.Name, s.Status.Code)
	}
	checkAttrs(t, set, []attribute.KeyValue{attribute.String("db.operation", "valkey PING")}, "db.system.name")
}
