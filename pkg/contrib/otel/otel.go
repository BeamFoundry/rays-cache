// Package otel provides OpenTelemetry metrics and tracing instrumentation for rays-cache.
//
// Underscore-importing this package registers [OtelCacheEventListener], which automatically
// binds to the container's [CacheManager] as a [CacheEventListener] and records OpenTelemetry
// counters and span events using the container's [otelmetric.MeterProvider] and
// [oteltrace.TracerProvider] (or global OpenTelemetry defaults when absent).
package otel

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	oteltrace "go.opentelemetry.io/otel/trace"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	instrumentationScope = "github.com/BeamFoundry/rays-cache/pkg/contrib/otel"
	attrCacheName        = "cache.name"
	attrCacheTier        = "cache.tier"
	attrCacheReason      = "cache.reason"
)

type otelCacheConfig struct {
	withoutMetrics bool
	withoutTraces  bool
}

// OtelCacheEventListener implements [CacheEventListener] to emit OpenTelemetry metrics and trace events.
type OtelCacheEventListener struct {
	Component

	env            Environment `@:"Inject"`
	hits           otelmetric.Int64Counter
	misses         otelmetric.Int64Counter
	sets           otelmetric.Int64Counter
	evictions      otelmetric.Int64Counter
	deletes        otelmetric.Int64Counter
	clears         otelmetric.Int64Counter
	l2Errors       otelmetric.Int64Counter
	tracer         oteltrace.Tracer
	meterProvider  Optional[otelmetric.MeterProvider] `@:"Inject"`
	tracerProvider Optional[oteltrace.TracerProvider] `@:"Inject"`
	metricsEnabled bool
	tracesEnabled  bool
}

var _ CacheEventListener = &OtelCacheEventListener{}

var _, _ = any(&OtelCacheEventListener{}).(Stereotype)

// NewOtelCacheEventListener creates a standalone [OtelCacheEventListener] for programmatic use or testing.
func NewOtelCacheEventListener(
	mp otelmetric.MeterProvider,
	tp oteltrace.TracerProvider,
	enableMetrics, enableTraces bool,
) (*OtelCacheEventListener, Error) {
	l := &OtelCacheEventListener{
		metricsEnabled: enableMetrics,
		tracesEnabled:  enableTraces,
	}
	if err := l.initInstruments(mp, tp); err != nil {
		return nil, err
	}
	return l, nil
}

// PostConstruct configures OpenTelemetry metrics and tracing instruments from `rays.cache.otel`.
func (l *OtelCacheEventListener) PostConstruct() Error {
	var cfg otelCacheConfig
	if l.env != nil {
		if err := l.env.ConfigUnmarshall("rays.cache.otel", &cfg); err != nil && err.Name() != "KeyNotFoundError" {
			return err
		}
	}
	l.metricsEnabled = !cfg.withoutMetrics
	l.tracesEnabled = !cfg.withoutTraces

	var mp otelmetric.MeterProvider
	if p, ok := l.meterProvider.Get(); ok {
		mp = p
	}
	var tp oteltrace.TracerProvider
	if p, ok := l.tracerProvider.Get(); ok {
		tp = p
	}
	return l.initInstruments(mp, tp)
}

func (l *OtelCacheEventListener) initInstruments(mp otelmetric.MeterProvider, tp oteltrace.TracerProvider) Error {
	if l.metricsEnabled {
		if mp == nil {
			mp = otel.GetMeterProvider()
		}
		meter := mp.Meter(instrumentationScope)
		specs := []struct {
			dest *otelmetric.Int64Counter
			name string
			desc string
		}{
			{&l.hits, "rays.cache.hits", "Number of cache hits"},
			{&l.misses, "rays.cache.misses", "Number of cache misses"},
			{&l.sets, "rays.cache.sets", "Number of cache sets"},
			{&l.evictions, "rays.cache.evictions", "Number of cache evictions and expirations"},
			{&l.deletes, "rays.cache.deletes", "Number of cache deletes"},
			{&l.clears, "rays.cache.clears", "Number of cache clears"},
			{&l.l2Errors, "rays.cache.l2.errors", "Number of L2 backend errors"},
		}
		for _, spec := range specs {
			counter, err := meter.Int64Counter(spec.name, otelmetric.WithDescription(spec.desc))
			if err != nil {
				return NewCacheWrappedError(CacheErrorName, err)
			}
			*spec.dest = counter
		}
	}

	if l.tracesEnabled {
		if tp == nil {
			tp = otel.GetTracerProvider()
		}
		l.tracer = tp.Tracer(instrumentationScope)
	}
	return nil
}

func (l *OtelCacheEventListener) OnHit(ctx context.Context, ev *CacheEvent) {
	attrs := baseAttrs(ev)
	if l.metricsEnabled && l.hits != nil {
		l.hits.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.hit", attrs, nil)
}

func (l *OtelCacheEventListener) OnMiss(ctx context.Context, ev *CacheEvent) {
	attrs := baseAttrs(ev)
	if l.metricsEnabled && l.misses != nil {
		l.misses.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.miss", attrs, nil)
}

func (l *OtelCacheEventListener) OnSet(ctx context.Context, ev *CacheEvent) {
	attrs := baseAttrs(ev)
	if l.metricsEnabled && l.sets != nil {
		l.sets.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.set", attrs, nil)
}

func (l *OtelCacheEventListener) OnEvict(ctx context.Context, ev *CacheEvent) {
	attrs := append(baseAttrs(ev), attribute.String(attrCacheReason, ev.Reason.String()))
	if l.metricsEnabled && l.evictions != nil {
		l.evictions.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.evict", attrs, nil)
}

func (l *OtelCacheEventListener) OnDelete(ctx context.Context, ev *CacheEvent) {
	attrs := append(baseAttrs(ev), attribute.String(attrCacheReason, ev.Reason.String()))
	if l.metricsEnabled && l.deletes != nil {
		l.deletes.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.delete", attrs, nil)
}

func (l *OtelCacheEventListener) OnClear(ctx context.Context, ev *CacheEvent) {
	attrs := append(baseAttrs(ev), attribute.String(attrCacheReason, ev.Reason.String()))
	if l.metricsEnabled && l.clears != nil {
		l.clears.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.clear", attrs, nil)
}

func (l *OtelCacheEventListener) OnL2Error(ctx context.Context, ev *CacheEvent) {
	attrs := baseAttrs(ev)
	if l.metricsEnabled && l.l2Errors != nil {
		l.l2Errors.Add(ctx, 1, otelmetric.WithAttributes(attrs...))
	}
	l.recordSpanEvent(ctx, "cache.l2.error", attrs, ev.Err)
}

func (l *OtelCacheEventListener) recordSpanEvent(ctx context.Context, name string, attrs []attribute.KeyValue, err error) {
	if !l.tracesEnabled || l.tracer == nil {
		return
	}
	span := oteltrace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		span.AddEvent(name, oteltrace.WithAttributes(attrs...))
		if err != nil {
			span.RecordError(err)
		}
		return
	}
	_, child := l.tracer.Start(ctx, name, oteltrace.WithAttributes(attrs...))
	if err != nil {
		child.RecordError(err)
	}
	child.End()
}

func baseAttrs(ev *CacheEvent) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String(attrCacheName, ev.CacheName),
		attribute.String(attrCacheTier, ev.Tier.String()),
	}
}
