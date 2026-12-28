package valkey

import (
	"context"
	"strings"
	"sync"
	"time"

	vk "github.com/valkey-io/valkey-go"

	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

// valkeyPubSub implements [messaging.PubSub] using Valkey native PUBLISH / SUBSCRIBE
// on top of the L2 [Store]'s underlying valkey-go client.
type valkeyPubSub struct {
	client vk.Client
	subs   map[*valkeySubscription]struct{}
	name   string
	mu     sync.Mutex
	closed bool
}

var _ messaging.PubSub = (*valkeyPubSub)(nil)

func newValkeyPubSub(name string, client vk.Client) *valkeyPubSub {
	return &valkeyPubSub{
		name:   name,
		client: client,
		subs:   make(map[*valkeySubscription]struct{}),
	}
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (p *valkeyPubSub) Publish(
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
		return messaging.NewMessagingError(messaging.MessagingClosedErrorName, "valkey pubsub is closed", "store", p.name)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cmd := p.client.B().Publish().Channel(topic).Message(vk.BinaryString(msg.Payload)).Build()
	if err := p.client.Do(ctx, cmd).Error(); err != nil {
		return messaging.NewMessagingWrappedError(messaging.MessagingPublishErrorName, err, "store", p.name, "topic", topic)
	}
	return nil
}

//nolint:contextcheck // Fallback to background context when caller passes nil
func (p *valkeyPubSub) PublishBatch(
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
		return messaging.NewMessagingError(messaging.MessagingClosedErrorName, "valkey pubsub is closed", "store", p.name)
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
	cmds := make([]vk.Completed, len(msgs))
	for i, msg := range msgs {
		cmds[i] = p.client.B().Publish().Channel(topic).Message(vk.BinaryString(msg.Payload)).Build()
	}
	for _, r := range p.client.DoMulti(ctx, cmds...) {
		if err := r.Error(); err != nil {
			return messaging.NewMessagingWrappedError(messaging.MessagingPublishErrorName, err, "store", p.name, "topic", topic)
		}
	}
	return nil
}

//nolint:contextcheck // Subscription lifetime intentionally outlives the Subscribe call context
func (p *valkeyPubSub) Subscribe(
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
			"native Valkey Pub/Sub is broadcast-only and does not support consumer groups",
			"store", p.name,
			"consumer_group", resolved.ConsumerGroup,
		)
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, "valkey pubsub is closed", "store", p.name)
	}
	p.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}

	dc, release := p.client.Dedicate()
	subCtx, subCancel := context.WithCancel(context.Background())

	hookDone := dc.SetPubSubHooks(vk.PubSubHooks{
		OnMessage: func(raw vk.PubSubMessage) {
			m := messaging.NewMessage("", []byte(raw.Message))
			m.SetContext(subCtx)
			// Native Valkey Pub/Sub is at-most-once broadcast; handler errors cannot be nacked on the wire.
			//nolint:errcheck // Fire-and-forget Valkey Pub/Sub delivery
			_ = handler(subCtx, m)
		},
	})

	// Wait for the server's SUBSCRIBE confirmation before returning so immediate publishes are not missed.
	if err := dc.Do(ctx, dc.B().Subscribe().Channel(topic).Build()).Error(); err != nil {
		subCancel()
		dc.SetPubSubHooks(vk.PubSubHooks{})
		release()
		if hookDone != nil {
			for range hookDone {
			}
		}
		return nil, messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, err, "store", p.name, "topic", topic)
	}

	sub := &valkeySubscription{
		parent:   p,
		dc:       dc,
		release:  release,
		cancel:   subCancel,
		hookDone: hookDone,
		topic:    topic,
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		//nolint:errcheck // valkeySubscription.Close always returns nil
		_ = sub.Close()
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, "valkey pubsub is closed", "store", p.name)
	}
	p.subs[sub] = struct{}{}
	p.mu.Unlock()

	return sub, nil
}

// Close closes all active Valkey Pub/Sub subscriptions opened through this adapter
// without closing the underlying L2 [Store]'s valkey-go client.
func (p *valkeyPubSub) Close() Error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	subs := make([]*valkeySubscription, 0, len(p.subs))
	for sub := range p.subs {
		subs = append(subs, sub)
	}
	p.subs = nil
	p.mu.Unlock()

	for _, sub := range subs {
		//nolint:errcheck // valkeySubscription.Close always returns nil
		_ = sub.Close()
	}
	return nil
}

type valkeySubscription struct {
	parent    *valkeyPubSub
	dc        vk.DedicatedClient
	release   func()
	cancel    context.CancelFunc
	hookDone  <-chan error
	topic     string
	closeOnce sync.Once
}

func (s *valkeySubscription) Topic() string {
	return s.topic
}

func (s *valkeySubscription) Close() Error {
	s.closeOnce.Do(func() {
		s.parent.mu.Lock()
		delete(s.parent.subs, s)
		s.parent.mu.Unlock()

		s.cancel()
		// Best-effort UNSUBSCRIBE with a bounded timeout before clearing hooks and releasing the connection.
		unsubCtx, unsubCancel := context.WithTimeout(context.Background(), 2*time.Second)
		//nolint:errcheck // Best-effort UNSUBSCRIBE during subscription teardown
		_ = s.dc.Do(unsubCtx, s.dc.B().Unsubscribe().Channel(s.topic).Build()).Error()
		unsubCancel()
		s.dc.SetPubSubHooks(vk.PubSubHooks{})
		s.release()
		if s.hookDone != nil {
			for range s.hookDone {
			}
		}
	})
	return nil
}
