package cache

import (
	"context"
	"strings"
	"sync"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const defaultBusSubscribeTimeout = 5 * time.Second

// MessagingBusOption configures a [MessagingInvalidationBus].
type MessagingBusOption func(*MessagingInvalidationBus)

// WithBusInstanceID sets the subscriber identifier passed to [messaging.WithSubscriberID].
func WithBusInstanceID(id string) MessagingBusOption {
	return func(b *MessagingInvalidationBus) {
		b.instanceID = strings.TrimSpace(id)
	}
}

// WithBusMarshaler overrides the [messaging.Marshaler] used to encode/decode [InvalidationEvent] payloads.
func WithBusMarshaler(m messaging.Marshaler) MessagingBusOption {
	return func(b *MessagingInvalidationBus) {
		if m != nil {
			b.marshaler = m
		}
	}
}

// WithBusLogger attaches a Rays [Logging] instance for warning logs on malformed remote payloads.
func WithBusLogger(logger Logging) MessagingBusOption {
	return func(b *MessagingInvalidationBus) {
		b.logger = logger
	}
}

// WithBusSubscribeTimeout bounds how long [MessagingInvalidationBus.Subscribe] waits for
// the underlying [messaging.PubSub] to confirm subscription setup (default 5s).
func WithBusSubscribeTimeout(d time.Duration) MessagingBusOption {
	return func(b *MessagingInvalidationBus) {
		if d > 0 {
			b.subscribeTimeout = d
		}
	}
}

// WithBusContext attaches a lifecycle parent context whose cancellation aborts any
// in-flight [MessagingInvalidationBus.Subscribe] attempt (e.g. on manager shutdown).
func WithBusContext(ctx context.Context) MessagingBusOption {
	return func(b *MessagingInvalidationBus) {
		if ctx != nil {
			b.baseCtx = ctx
		}
	}
}

// MessagingInvalidationBus implements [InvalidationBus] on top of any Rays [messaging.PubSub]
// (including Rays [messaging.MessagingProvider] brokers and L2-native Pub/Sub implementations
// such as Redis, Valkey, or Olric).
//
// Calling [MessagingInvalidationBus.Close] closes all subscriptions opened through this bus
// without closing the underlying borrowed [messaging.PubSub].
type MessagingInvalidationBus struct {
	pubsub           messaging.PubSub
	marshaler        messaging.Marshaler
	logger           Logging
	baseCtx          context.Context //nolint:containedctx // Lifecycle parent context for canceling in-flight Subscribe during shutdown
	topic            string
	instanceID       string
	subs             []messaging.Subscription
	subscribeTimeout time.Duration
	mu               sync.RWMutex
	closed           bool
}

var _ InvalidationBus = (*MessagingInvalidationBus)(nil)

// NewMessagingInvalidationBus creates a [MessagingInvalidationBus] publishing and subscribing on topic.
func NewMessagingInvalidationBus(
	pubsub messaging.PubSub,
	topic string,
	opts ...MessagingBusOption,
) (*MessagingInvalidationBus, Error) {
	if pubsub == nil {
		return nil, NewCacheError(CacheConfigErrorName, "messaging pubsub cannot be nil")
	}
	trimmedTopic := strings.TrimSpace(topic)
	if trimmedTopic == "" {
		return nil, NewCacheError(CacheConfigErrorName, "invalidation topic cannot be empty")
	}
	bus := &MessagingInvalidationBus{
		pubsub:           pubsub,
		marshaler:        messaging.DefaultMarshaler(),
		baseCtx:          context.Background(),
		topic:            trimmedTopic,
		subscribeTimeout: defaultBusSubscribeTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(bus)
		}
	}
	return bus, nil
}

// Topic returns the messaging topic / Pub/Sub channel used by this bus.
func (b *MessagingInvalidationBus) Topic() string {
	return b.topic
}

// Publish marshals event and publishes it to the configured topic.
//
//nolint:contextcheck // Fallback to background context when caller passes nil
func (b *MessagingInvalidationBus) Publish(ctx context.Context, event *InvalidationEvent) Error {
	if event == nil {
		return nil
	}
	b.mu.RLock()
	closed := b.closed
	b.mu.RUnlock()
	if closed {
		return NewCacheError(CacheClosedErrorName, "invalidation bus is closed", "topic", b.topic)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return messaging.PublishTyped(ctx, b.pubsub, b.marshaler, b.topic, event)
}

// Subscribe registers handler on the configured topic using [messaging.WithBroadcast] delivery
// and a bounded subscription setup context.
func (b *MessagingInvalidationBus) Subscribe(handler func(context.Context, *InvalidationEvent) Error) Error {
	if handler == nil {
		return NewCacheError(CacheConfigErrorName, "invalidation handler cannot be nil")
	}
	b.mu.RLock()
	closed := b.closed
	b.mu.RUnlock()
	if closed {
		return NewCacheError(CacheClosedErrorName, "invalidation bus is closed", "topic", b.topic)
	}

	subOpts := []messaging.SubscribeOption{messaging.WithBroadcast()}
	if b.instanceID != "" {
		subOpts = append(subOpts, messaging.WithSubscriberID(b.instanceID))
	}

	msgHandler := func(ctx context.Context, msg *messaging.Message) Error {
		if msg == nil {
			return nil
		}
		var ev InvalidationEvent
		if err := b.marshaler.Unmarshal(msg.Payload, &ev); err != nil {
			if b.logger != nil {
				b.logger.WarnContext(ctx, "Dropping malformed cache invalidation payload", "topic", b.topic, "error", err.Error())
			}
			return nil
		}
		return handler(ctx, &ev)
	}

	subCtx, cancel := context.WithTimeout(b.baseCtx, b.subscribeTimeout)
	defer cancel()

	sub, err := b.pubsub.Subscribe(subCtx, b.topic, msgHandler, subOpts...)
	if err != nil {
		return err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		//nolint:errcheck // Best-effort unsubscribe if bus closed concurrently while subscribing
		_ = sub.Close()
		return NewCacheError(CacheClosedErrorName, "invalidation bus is closed", "topic", b.topic)
	}
	b.subs = append(b.subs, sub)
	b.mu.Unlock()
	return nil
}

// Close unsubscribes all active subscriptions created by this bus without closing the borrowed [messaging.PubSub].
func (b *MessagingInvalidationBus) Close() Error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	subs := b.subs
	b.subs = nil
	b.mu.Unlock()

	var firstErr Error
	for _, sub := range subs {
		if err := sub.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
