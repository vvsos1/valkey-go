package valkeyotel

import (
	"context"
	"crypto/tls"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/valkey-io/valkey-go"
)

var (
	defaultHistogramBuckets = []float64{
		.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10,
	}
)

// MetricAttrs set additional attributes to append to each metric.
func MetricAttrs(attrs ...attribute.KeyValue) Option {
	return func(o *otelclient) {
		mAttrs := metric.WithAttributeSet(attribute.NewSet(attrs...))
		// Allocate slices once and use many times
		o.addOpts = []metric.AddOption{mAttrs}
		o.recordOpts = []metric.RecordOption{mAttrs}
		o.metricAttrs = attrs
	}
}

// WithMeterProvider sets the MeterProvider for the otelclient.
func WithMeterProvider(provider metric.MeterProvider) Option {
	return func(o *otelclient) {
		o.meterProvider = provider
	}
}

// WithOperationMetricAttr sets the operation name as an attribute for duration and error metrics.
// This may cause memory usage to increase with the number of commands used.
// db.client.operation.duration always has the operation name.
func WithOperationMetricAttr() Option {
	return func(cli *otelclient) {
		cli.opAttr = true
	}
}

type HistogramOption struct {
	Buckets []float64
}

type dialMetrics struct {
	attempt    metric.Int64Counter
	success    metric.Int64Counter
	counts     metric.Int64UpDownCounter
	latency    metric.Float64Histogram
	addOpts    []metric.AddOption
	recordOpts []metric.RecordOption
}

type dialTracer struct {
	trace.Tracer
	tAttrs  trace.SpanStartEventOption
	semconv semconvMode
}

// WithHistogramOption sets the HistogramOption: the bucket boundaries, in seconds, of the
// latency histograms valkey_command_duration_seconds and valkey_dial_latency.
// If not set, DefaultHistogramBuckets will be used.
// It also applies to db.client.operation.duration, which otherwise uses the boundaries
// recommended by the semantic conventions.
func WithHistogramOption(histogramOption HistogramOption) Option {
	return func(cli *otelclient) {
		cli.histogramOption = histogramOption
	}
}

// NewClient creates a new Client.
// The following metrics are recorded:
// - valkey_dial_attempt: number of dial attempts
// - valkey_dial_success: number of successful dials
// - valkey_dial_conns: number of active connections
// - valkey_dial_latency: dial latency in seconds
func NewClient(clientOption valkey.ClientOption, opts ...Option) (valkey.Client, error) {
	oclient, err := newClient(opts...)
	if err != nil {
		return nil, err
	}

	if len(clientOption.InitAddress) == 1 {
		oclient.setServer(clientOption.InitAddress[0])
	}

	if clientOption.DialCtxFn == nil {
		clientOption.DialCtxFn = defaultDialFn
		if clientOption.DialFn != nil {
			clientOption.DialCtxFn = func(_ context.Context, s string, dialer *net.Dialer, config *tls.Config) (conn net.Conn, err error) {
				return clientOption.DialFn(s, dialer, config)
			}
		}
	}

	metrics := dialMetrics{
		addOpts:    oclient.addOpts,
		recordOpts: oclient.recordOpts,
	}

	metrics.attempt, err = oclient.meter.Int64Counter("valkey_dial_attempt")
	if err != nil {
		return nil, err
	}

	metrics.success, err = oclient.meter.Int64Counter("valkey_dial_success")
	if err != nil {
		return nil, err
	}

	metrics.counts, err = oclient.meter.Int64UpDownCounter("valkey_dial_conns")
	if err != nil {
		return nil, err
	}

	metrics.latency, err = oclient.meter.Float64Histogram(
		"valkey_dial_latency",
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(oclient.histogramOption.Buckets...),
	)
	if err != nil {
		return nil, err
	}

	clientOption.DialCtxFn = trackDialing(metrics, dialTracer{Tracer: oclient.tracer, tAttrs: oclient.tAttrs, semconv: oclient.semconv}, clientOption.DialCtxFn)

	cli, err := valkey.NewClient(clientOption)
	if err != nil {
		return nil, err
	}
	oclient.client = cli

	return oclient, nil
}

// setServer sets the server the client is configured with.
func (o *otelclient) setServer(addr string) {
	o.sAttrs = serverAttrs(addr)
	if !o.semconv.preview() {
		return
	}
	attrs, target := semconvServer(addr)
	o.serverAttrs = attrs
	if o.targetInSpanName {
		o.spanTarget = target
	}
	if !o.semconv.legacy() {
		o.sAttrs = trace.WithAttributes(attrs...)
	}
}

func newClient(opts ...Option) (*otelclient, error) {
	cli := &otelclient{
		sAttrs: trace.WithAttributes(),
		tAttrs: trace.WithAttributes(),
	}
	cli.semconv = semconvModeFromEnv()
	for _, opt := range opts {
		opt(cli)
	}
	cli.cacheLocalOpts = []metric.RecordOption{metric.WithAttributeSet(attribute.NewSet(
		append(slices.Clone(cli.metricAttrs), cacheSource.String(cacheSourceLocal))...))}
	cli.cacheRemoteOpts = []metric.RecordOption{metric.WithAttributeSet(attribute.NewSet(
		append(slices.Clone(cli.metricAttrs), cacheSource.String(cacheSourceRemote))...))}
	operationBuckets := cli.histogramOption.Buckets
	if operationBuckets == nil {
		operationBuckets = semconvHistogramBuckets
	}
	if cli.histogramOption.Buckets == nil {
		cli.histogramOption.Buckets = defaultHistogramBuckets
	}
	if cli.meterProvider == nil {
		cli.meterProvider = otel.GetMeterProvider() // Default to global MeterProvider
	}
	if cli.tracerProvider == nil {
		cli.tracerProvider = otel.GetTracerProvider() // Default to global TracerProvider
	}
	cli.previewOpNameResolver = cli.opNameResolver
	if cli.opNameResolver == nil {
		cli.previewOpNameResolver = semconvOpNameResolver{}
		cli.opNameResolver = &DefaultOpNameResolver{Limit: 5}
	}
	cli.targetInSpanName = cli.spanNameFormatter == nil
	if cli.spanNameFormatter == nil {
		cli.spanNameFormatter = defaultSpanNameFormatter
	}

	// Now that we have the meterProvider and tracerProvider, get the Meter and Tracer
	cli.meter = cli.meterProvider.Meter(name)
	cli.tracer = cli.tracerProvider.Tracer(name)
	// Now create the counters using the meter
	var err error
	cli.cscMiss, err = cli.meter.Int64Counter("valkey_do_cache_miss")
	if err != nil {
		return nil, err
	}
	cli.cscHits, err = cli.meter.Int64Counter("valkey_do_cache_hits")
	if err != nil {
		return nil, err
	}
	if cli.semconv.preview() {
		cli.operationDuration, err = cli.meter.Float64Histogram(
			"db.client.operation.duration",
			metric.WithUnit("s"),
			metric.WithDescription("Duration of database client operations."),
			metric.WithExplicitBucketBoundaries(operationBuckets...),
		)
		if err != nil {
			return nil, err
		}
	}
	if !cli.semconv.legacy() {
		return cli, nil
	}
	cli.duration, err = cli.meter.Float64Histogram(
		"valkey_command_duration_seconds",
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(cli.histogramOption.Buckets...),
	)
	if err != nil {
		return nil, err
	}
	cli.errors, err = cli.meter.Int64Counter("valkey_command_errors")
	if err != nil {
		return nil, err
	}
	return cli, nil
}

func trackDialing(m dialMetrics, t dialTracer, dialFn func(context.Context, string, *net.Dialer, *tls.Config) (conn net.Conn, err error)) func(context.Context, string, *net.Dialer, *tls.Config) (conn net.Conn, err error) {
	return func(ctx context.Context, dst string, dialer *net.Dialer, tlsConfig *tls.Config) (conn net.Conn, err error) {
		ctx, span := t.Start(ctx, "valkey.dial", kind, trace.WithAttributes(t.semconv.systemAttrs()...), serverAttrs(dst), t.tAttrs)
		defer func() { t.semconv.endSpan(span, err) }()

		m.attempt.Add(ctx, 1, m.addOpts...)

		start := time.Now()

		conn, err = dialFn(ctx, dst, dialer, tlsConfig)
		if err != nil {
			return nil, err
		}

		// Use floating point division for higher precision (instead of Seconds method).
		m.latency.Record(ctx, float64(time.Since(start))/float64(time.Second), m.recordOpts...)
		m.success.Add(ctx, 1, m.addOpts...)
		m.counts.Add(ctx, 1, m.addOpts...)

		return &connTracker{
			Conn:    conn,
			counts:  m.counts,
			addOpts: m.addOpts,
			once:    0,
		}, nil
	}
}

type connTracker struct {
	net.Conn
	counts  metric.Int64UpDownCounter
	addOpts []metric.AddOption
	once    int32
}

func (t *connTracker) Close() error {
	if atomic.CompareAndSwapInt32(&t.once, 0, 1) {
		t.counts.Add(context.Background(), -1, t.addOpts...)
	}

	return t.Conn.Close()
}

func defaultDialFn(ctx context.Context, dst string, dialer *net.Dialer, cfg *tls.Config) (conn net.Conn, err error) {
	if cfg != nil {
		td := tls.Dialer{NetDialer: dialer, Config: cfg}
		return td.DialContext(ctx, "tcp", dst)
	}
	return dialer.DialContext(ctx, "tcp", dst)
}

func serverAttrs(dst string) trace.SpanStartEventOption {
	if addr, port, err := net.SplitHostPort(dst); err == nil {
		if port, err := strconv.Atoi(port); err == nil {
			return trace.WithAttributes(attribute.String("server.address", addr), attribute.Int("server.port", port))
		}
	}
	return trace.WithAttributes(attribute.String("server.address", dst))
}

func defaultSpanNameFormatter(_ context.Context, op string) string {
	return op
}
