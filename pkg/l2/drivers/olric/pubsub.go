package olric

import (
	"context"
	"strings"
	"sync"
	"time"

	olriclib "github.com/olric-data/olric"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultOlricSubscribeTimeout = 5 * time.Second
	errMsgEmptyTopic             = "topic cannot be empty"
	errMsgPubSubClosed           = "olric pubsub is closed"
)

type olricSubscriptionConn interface {
	Receive(ctx context.Context) (any, error)
	Channel(opts ...goredis.ChannelOption) <-chan *goredis.Message
	Close() error
}

type olricPubSubClient interface {
	Publish(ctx context.Context, channel string, message any) (int64, error)
	Subscribe(ctx context.Context, channels ...string) olricSubscriptionConn
}

type pubSubAdapter struct {
	ps *olriclib.PubSub
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by olricPubSub
func (a pubSubAdapter) Publish(ctx context.Context, channel string, message any) (int64, error) {
	return a.ps.Publish(ctx, channel, message)
}

func (a pubSubAdapter) Subscribe(ctx context.Context, channels ...string) olricSubscriptionConn {
	return a.ps.Subscribe(ctx, channels...)
}

// olricPubSub implements [messaging.PubSub] using Olric's native cluster-wide PUBLISH / SUBSCRIBE
// on top of the L2 [Store]'s underlying Olric client.
type olricPubSub struct {
	client           olricClient
	ps               olricPubSubClient
	subs             map[*olricSubscription]struct{}
	name             string
	pubsubOpts       []olriclib.PubSubOption
	subscribeTimeout time.Duration
	mu               sync.Mutex
	closed           bool
}

var _ messaging.PubSub = (*olricPubSub)(nil)

func newOlricPubSub(name string, client olricClient, opts ...olriclib.PubSubOption) *olricPubSub {
	return &olricPubSub{
		name:             name,
		client:           client,
		pubsubOpts:       append([]olriclib.PubSubOption(nil), opts...),
		subs:             make(map[*olricSubscription]struct{}),
		subscribeTimeout: defaultOlricSubscribeTimeout,
	}
}

func (p *olricPubSub) ensurePubSub(errName, topic string) (olricPubSubClient, Error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, errMsgPubSubClosed, "store", p.name)
	}
	if p.ps != nil {
		return p.ps, nil
	}
	ps, err := p.client.NewPubSub(p.pubsubOpts...)
	if err != nil {
		return nil, messaging.NewMessagingWrappedError(errName, err, "store", p.name, "topic", topic)
	}
	p.ps = ps
	return ps, nil
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (p *olricPubSub) Publish(
	ctx context.Context,
	topic string,
	msg *messaging.Message,
	_ ...messaging.PublishOption,
) Error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return messaging.NewMessagingError(messaging.MessagingConfigErrorName, errMsgEmptyTopic, "store", p.name)
	}
	if msg == nil {
		return messaging.NewMessagingError(messaging.MessagingConfigErrorName, "message cannot be nil", "store", p.name, "topic", topic)
	}
	ps, err := p.ensurePubSub(messaging.MessagingPublishErrorName, topic)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, pubErr := ps.Publish(ctx, topic, msg.Payload); pubErr != nil {
		return messaging.NewMessagingWrappedError(messaging.MessagingPublishErrorName, pubErr, "store", p.name, "topic", topic)
	}
	return nil
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (p *olricPubSub) PublishBatch(
	ctx context.Context,
	topic string,
	msgs []*messaging.Message,
	_ ...messaging.PublishOption,
) Error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return messaging.NewMessagingError(messaging.MessagingConfigErrorName, errMsgEmptyTopic, "store", p.name)
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return messaging.NewMessagingError(messaging.MessagingClosedErrorName, errMsgPubSubClosed, "store", p.name)
	}
	if len(msgs) == 0 {
		return nil
	}
	for _, msg := range msgs {
		if msg == nil {
			return messaging.NewMessagingError(messaging.MessagingConfigErrorName, "message in batch cannot be nil", "store", p.name, "topic", topic)
		}
	}
	ps, err := p.ensurePubSub(messaging.MessagingPublishErrorName, topic)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for _, msg := range msgs {
		if _, pubErr := ps.Publish(ctx, topic, msg.Payload); pubErr != nil {
			return messaging.NewMessagingWrappedError(messaging.MessagingPublishErrorName, pubErr, "store", p.name, "topic", topic)
		}
	}
	return nil
}

//nolint:contextcheck // Subscription lifetime intentionally outlives the Subscribe call context
func (p *olricPubSub) Subscribe(
	ctx context.Context,
	topic string,
	handler messaging.HandlerFunc,
	opts ...messaging.SubscribeOption,
) (messaging.Subscription, Error) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, messaging.NewMessagingError(messaging.MessagingConfigErrorName, errMsgEmptyTopic, "store", p.name)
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
			"native Olric Pub/Sub is broadcast-only and does not support consumer groups",
			"store", p.name,
			"consumer_group", resolved.ConsumerGroup,
		)
	}
	ps, psErr := p.ensurePubSub(messaging.MessagingSubscribeErrorName, topic)
	if psErr != nil {
		return nil, psErr
	}

	if ctx == nil {
		ctx = context.Background()
	}
	ackCtx := ctx
	var ackCancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ackCtx, ackCancel = context.WithTimeout(ctx, p.subscribeTimeout)
		defer ackCancel()
	}

	conn := ps.Subscribe(ackCtx, topic)
	// Wait for SUBSCRIBE confirmation with a bounded deadline so stalled nodes cannot hang callers.
	if _, err := conn.Receive(ackCtx); err != nil {
		//nolint:errcheck // Best-effort close on failed SUBSCRIBE confirmation
		_ = conn.Close()
		return nil, messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, err, "store", p.name, "topic", topic)
	}

	subCtx, subCancel := context.WithCancel(context.Background())
	sub := &olricSubscription{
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
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, errMsgPubSubClosed, "store", p.name)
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
				// Native Olric Pub/Sub is at-most-once broadcast; handler errors cannot be nacked on the wire.
				//nolint:errcheck // Fire-and-forget Olric Pub/Sub delivery
				_ = handler(subCtx, m)
			}
		}
	}()

	return sub, nil
}

// Close closes all active Olric Pub/Sub subscriptions opened through this adapter
// without closing the underlying L2 [Store]'s Olric client.
func (p *olricPubSub) Close() Error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	subs := make([]*olricSubscription, 0, len(p.subs))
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

type olricSubscription struct {
	parent    *olricPubSub
	conn      olricSubscriptionConn
	cancel    context.CancelFunc
	done      chan struct{}
	closeErr  Error
	topic     string
	closeOnce sync.Once
}

func (s *olricSubscription) Topic() string {
	return s.topic
}

// Close stops future message delivery and closes the underlying Pub/Sub connection.
// It intentionally does not block waiting for the delivery goroutine so calling Close from
// inside a delivery handler returns immediately without deadlocking.
func (s *olricSubscription) Close() Error {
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
