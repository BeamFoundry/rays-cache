package redis

import (
	"context"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const defaultRedisSubscribeTimeout = 5 * time.Second

type redisSubscriptionConn interface {
	Receive(ctx context.Context) (any, error)
	Channel(opts ...goredis.ChannelOption) <-chan *goredis.Message
	Close() error
}

// redisPubSub implements [messaging.PubSub] using Redis native PUBLISH / SUBSCRIBE
// on top of the L2 [Store]'s underlying go-redis client.
type redisPubSub struct {
	client           redisClient
	subscribeFn      func(ctx context.Context, channel string) redisSubscriptionConn
	subs             map[*redisSubscription]struct{}
	name             string
	subscribeTimeout time.Duration
	mu               sync.Mutex
	closed           bool
}

var _ messaging.PubSub = (*redisPubSub)(nil)

func newRedisPubSub(name string, client redisClient) *redisPubSub {
	return &redisPubSub{
		name:             name,
		client:           client,
		subs:             make(map[*redisSubscription]struct{}),
		subscribeTimeout: defaultRedisSubscribeTimeout,
	}
}

func (p *redisPubSub) openSubscription(ctx context.Context, channel string) redisSubscriptionConn {
	if p.subscribeFn != nil {
		return p.subscribeFn(ctx, channel)
	}
	return p.client.Subscribe(ctx, channel)
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (p *redisPubSub) Publish(
	ctx context.Context,
	topic string,
	msg *messaging.Message,
	_ ...messaging.PublishOption,
) Error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return messaging.NewMessagingError(messaging.MessagingConfigErrorName, "topic cannot be empty", "store", p.name)
	}
	if msg == nil {
		return messaging.NewMessagingError(messaging.MessagingConfigErrorName, "message cannot be nil", "store", p.name, "topic", topic)
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return messaging.NewMessagingError(messaging.MessagingClosedErrorName, "redis pubsub is closed", "store", p.name)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.client.Publish(ctx, topic, msg.Payload).Err(); err != nil {
		return messaging.NewMessagingWrappedError(messaging.MessagingPublishErrorName, err, "store", p.name, "topic", topic)
	}
	return nil
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (p *redisPubSub) PublishBatch(
	ctx context.Context,
	topic string,
	msgs []*messaging.Message,
	_ ...messaging.PublishOption,
) Error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return messaging.NewMessagingError(messaging.MessagingConfigErrorName, "topic cannot be empty", "store", p.name)
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return messaging.NewMessagingError(messaging.MessagingClosedErrorName, "redis pubsub is closed", "store", p.name)
	}
	if len(msgs) == 0 {
		return nil
	}
	for _, msg := range msgs {
		if msg == nil {
			return messaging.NewMessagingError(messaging.MessagingConfigErrorName, "message in batch cannot be nil", "store", p.name, "topic", topic)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pipe := p.client.Pipeline()
	for _, msg := range msgs {
		pipe.Publish(ctx, topic, msg.Payload)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return messaging.NewMessagingWrappedError(messaging.MessagingPublishErrorName, err, "store", p.name, "topic", topic)
	}
	return nil
}

//nolint:contextcheck // Subscription lifetime intentionally outlives the Subscribe call context
func (p *redisPubSub) Subscribe(
	ctx context.Context,
	topic string,
	handler messaging.HandlerFunc,
	opts ...messaging.SubscribeOption,
) (messaging.Subscription, Error) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, messaging.NewMessagingError(messaging.MessagingConfigErrorName, "topic cannot be empty", "store", p.name)
	}
	if handler == nil {
		return nil, messaging.NewMessagingError(messaging.MessagingConfigErrorName, "handler cannot be nil", "store", p.name, "topic", topic)
	}
	resolved, optErr := messaging.ApplySubscribeOptions(opts...)
	if optErr != nil {
		return nil, optErr
	}
	if resolved.ConsumerGroup != "" {
		return nil, messaging.NewMessagingError(
			messaging.MessagingConfigErrorName,
			"native Redis Pub/Sub is broadcast-only and does not support consumer groups",
			"store", p.name,
			"consumer_group", resolved.ConsumerGroup,
		)
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, "redis pubsub is closed", "store", p.name)
	}
	p.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	ackCtx := ctx
	var ackCancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ackCtx, ackCancel = context.WithTimeout(ctx, p.subscribeTimeout)
		defer ackCancel()
	}

	conn := p.openSubscription(ackCtx, topic)
	// Wait for the server's SUBSCRIBE confirmation with a bounded deadline so stalled servers cannot hang callers.
	if _, err := conn.Receive(ackCtx); err != nil {
		//nolint:errcheck // Best-effort close on failed SUBSCRIBE confirmation
		_ = conn.Close()
		return nil, messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, err, "store", p.name, "topic", topic)
	}

	subCtx, subCancel := context.WithCancel(context.Background())
	sub := &redisSubscription{
		parent: p,
		conn:   conn,
		cancel: subCancel,
		done:   make(chan struct{}),
		topic:  topic,
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		subCancel()
		//nolint:errcheck // Best-effort close when pubsub closed concurrently during Subscribe
		_ = conn.Close()
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, "redis pubsub is closed", "store", p.name)
	}
	p.subs[sub] = struct{}{}
	p.mu.Unlock()

	ch := conn.Channel()
	go func() {
		defer close(sub.done)
		for {
			select {
			case <-subCtx.Done():
				return
			case raw, ok := <-ch:
				if !ok || subCtx.Err() != nil {
					return
				}
				m := messaging.NewMessage("", []byte(raw.Payload))
				m.SetContext(subCtx)
				// Native Redis Pub/Sub is at-most-once broadcast; handler errors cannot be nacked on the wire.
				//nolint:errcheck // Fire-and-forget Redis Pub/Sub delivery
				_ = handler(subCtx, m)
			}
		}
	}()

	return sub, nil
}

// Close closes all active Redis Pub/Sub subscriptions opened through this adapter
// without closing the underlying L2 [Store]'s go-redis client.
func (p *redisPubSub) Close() Error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	subs := make([]*redisSubscription, 0, len(p.subs))
	for sub := range p.subs {
		subs = append(subs, sub)
	}
	p.subs = nil
	p.mu.Unlock()

	var firstErr Error
	for _, sub := range subs {
		if err := sub.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type redisSubscription struct {
	parent    *redisPubSub
	conn      redisSubscriptionConn
	cancel    context.CancelFunc
	done      chan struct{}
	closeErr  Error
	topic     string
	closeOnce sync.Once
}

func (s *redisSubscription) Topic() string {
	return s.topic
}

// Close stops future message delivery and closes the underlying Redis Pub/Sub connection.
// It intentionally does not block waiting for the delivery goroutine so calling Close from
// inside a delivery handler returns immediately without deadlocking.
func (s *redisSubscription) Close() Error {
	s.closeOnce.Do(func() {
		s.parent.mu.Lock()
		delete(s.parent.subs, s)
		s.parent.mu.Unlock()

		s.cancel()
		if err := s.conn.Close(); err != nil {
			s.closeErr = messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, err, "store", s.parent.name, "topic", s.topic)
		}
	})
	return s.closeErr
}
