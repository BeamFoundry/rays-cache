package otel_test

import (
	"context"
	"errors"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"

	cacheotel "github.com/BeamFoundry/rays-cache/pkg/contrib/otel"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestOtelContrib(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "OTel Contrib Suite")
}

var (
	testMP otelmetric.MeterProvider
	testTP oteltrace.TracerProvider
)

type errMeterProvider struct {
	noop.MeterProvider
}

func (errMeterProvider) Meter(_ string, _ ...otelmetric.MeterOption) otelmetric.Meter {
	return errMeter{}
}

type errMeter struct {
	noop.Meter
}

func (errMeter) Int64Counter(_ string, _ ...otelmetric.Int64CounterOption) (otelmetric.Int64Counter, error) {
	return nil, errors.New("counter init failed")
}

type testOtelProviders struct {
	Configuration
}

func (*testOtelProviders) MeterProvider() otelmetric.MeterProvider  { return testMP }
func (*testOtelProviders) TracerProvider() oteltrace.TracerProvider { return testTP }

var _ = Describe("OpenTelemetry CacheEventListener", func() {
	It("records metrics and span events (both standalone spans and active parent spans)", func() {
		ctx := context.Background()
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		exporter := tracetest.NewInMemoryExporter()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
		defer func() { Expect(tp.Shutdown(ctx)).NotTo(HaveOccurred()) }()

		listener, err := cacheotel.NewOtelCacheEventListener(mp, tp, true, true)
		Expect(err).NotTo(HaveOccurred())

		ev := &CacheEvent{
			CacheName: "users",
			Key:       "k1",
			Tier:      CacheTiers.L1,
			Reason:    InvalidationReasons.DELETE,
		}
		errEv := &CacheEvent{
			CacheName: "users",
			Key:       "k1",
			Tier:      CacheTiers.L2,
			Err:       NewCacheError(CacheL2ErrorName, "timeout"),
		}

		// Without active span -> creates standalone child spans
		listener.OnHit(ctx, ev)
		listener.OnMiss(ctx, ev)
		listener.OnSet(ctx, ev)
		listener.OnEvict(ctx, ev)
		listener.OnDelete(ctx, ev)
		listener.OnClear(ctx, ev)
		listener.OnL2Error(ctx, errEv)

		// With active parent span -> attaches span events & records error on active span
		parentCtx, parentSpan := tp.Tracer("test").Start(ctx, "parent")
		listener.OnHit(parentCtx, ev)
		listener.OnL2Error(parentCtx, errEv)
		parentSpan.End()

		// With remote non-recording SpanContext (IsValid=true, IsRecording=false) -> starts child span
		remoteSC := oteltrace.NewSpanContext(oteltrace.SpanContextConfig{
			TraceID:    oteltrace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			SpanID:     oteltrace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
			TraceFlags: oteltrace.FlagsSampled,
			Remote:     true,
		})
		remoteCtx := oteltrace.ContextWithRemoteSpanContext(ctx, remoteSC)
		beforeCount := len(exporter.GetSpans())
		listener.OnHit(remoteCtx, ev)
		Expect(exporter.GetSpans()).To(HaveLen(beforeCount + 1))

		var rm metricdata.ResourceMetrics
		Expect(reader.Collect(ctx, &rm)).NotTo(HaveOccurred())
		Expect(rm.ScopeMetrics).NotTo(BeEmpty())
		Expect(rm.ScopeMetrics[0].Metrics).To(HaveLen(7))

		spans := exporter.GetSpans()
		Expect(len(spans)).To(BeNumerically(">=", 8))

		// Disabled metrics & traces constructor
		disabled, err := cacheotel.NewOtelCacheEventListener(nil, nil, false, false)
		Expect(err).NotTo(HaveOccurred())
		disabled.OnHit(ctx, ev)

		// Global fallback providers when nil passed
		global, err := cacheotel.NewOtelCacheEventListener(nil, nil, true, true)
		Expect(err).NotTo(HaveOccurred())
		global.OnHit(ctx, ev)

		// Failing MeterProvider returns wrapped error
		_, err = cacheotel.NewOtelCacheEventListener(errMeterProvider{}, nil, true, false)
		Expect(err).To(HaveOccurred())
	})

	It("fails PostConstruct when rays.cache.otel config has invalid types", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"withoutMetrics": "not-a-bool",
		}, "rays.cache.otel")).NotTo(HaveOccurred())
		Expect(GetContainer().Initialize()).To(HaveOccurred())
	})

	It("auto-configures via Rays DI with rays.cache.otel properties", func() {
		GetContainer().EnableScanning()
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		tp := sdktrace.NewTracerProvider()
		defer func() { Expect(tp.Shutdown(context.Background())).NotTo(HaveOccurred()) }()

		testMP = mp
		testTP = tp
		defer func() {
			testMP = nil
			testTP = nil
		}()
		AddBeamFor(&testOtelProviders{})
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"withoutMetrics": false,
			"withoutTraces":  false,
		}, "rays.cache.otel")).NotTo(HaveOccurred())
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		l := GetBeamDefaultInstance[*cacheotel.OtelCacheEventListener]()
		Expect(l).NotTo(BeNil())
		l.OnHit(context.Background(), &CacheEvent{CacheName: "di", Tier: CacheTiers.L1})

		var rm metricdata.ResourceMetrics
		Expect(reader.Collect(context.Background(), &rm)).NotTo(HaveOccurred())
		Expect(rm.ScopeMetrics).NotTo(BeEmpty())
	})
})
