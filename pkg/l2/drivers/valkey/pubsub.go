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

const (
	defaultValkeySubscribeTimeout = 5 * time.Second
	defaultValkeyReconnectBase    = 50 * time.Millisecond
	defaultValkeyReconnectMax     = 2 * time.Second
	valkeyUnsubscribeTimeout      = 2 * time.Second
)

// valkeyPubSub implements [messaging.PubSub] using Valkey native PUBLISH / SUBSCRIBE
// on top of the L2 [Store]'s underlying valkey-go client.
type valkeyPubSub struct {
	client           vk.Client
	subs             map[*valkeySubscription]struct{}
	name             string
	dedicateWaiters  []chan dedicatedBinding
	subscribeTimeout time.Duration
	reconnectBase    time.Duration
	reconnectMax     time.Duration
	mu               sync.Mutex
	dedicateActive   bool
	closed           bool
}

var _ messaging.PubSub = (*valkeyPubSub)(nil)

func newValkeyPubSub(name string, client vk.Client) *valkeyPubSub {
	return &valkeyPubSub{
		name:             name,
		client:           client,
		subs:             make(map[*valkeySubscription]struct{}),
		subscribeTimeout: defaultValkeySubscribeTimeout,
		reconnectBase:    defaultValkeyReconnectBase,
		reconnectMax:     defaultValkeyReconnectMax,
	}
}

type dedicatedBinding struct {
	dc       vk.DedicatedClient
	release  func()
	hookDone <-chan error
}

// acquireDedicated bounds valkey-go's context-unaware Client.Dedicate() call against ctx
// while ensuring at most ONE goroutine per adapter blocks in Client.Dedicate() at a time.
// If all waiters time out or the adapter closes before Dedicate() returns, the eventual
// dedicated connection is immediately released so no pool slot or goroutine is leaked.
func (p *valkeyPubSub) acquireDedicated(ctx context.Context, topic string) (dedicatedBinding, Error) {
	if err := ctx.Err(); err != nil {
		return dedicatedBinding{}, messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, err, "store", p.name, "topic", topic)
	}
	waiter := make(chan dedicatedBinding, 1)
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return dedicatedBinding{}, messaging.NewMessagingError(messaging.MessagingClosedErrorName, "valkey pubsub is closed", "store", p.name)
	}
	p.dedicateWaiters = append(p.dedicateWaiters, waiter)
	if !p.dedicateActive {
		p.dedicateActive = true
		go p.runDedicate()
	}
	p.mu.Unlock()

	select {
	case res := <-waiter:
		return res, nil
	case <-ctx.Done():
		p.mu.Lock()
		removed := removeDedicateWaiter(&p.dedicateWaiters, waiter)
		p.mu.Unlock()
		if !removed {
			// runDedicate already popped this waiter and will send the connection into its buffered channel;
			// drain and release asynchronously so canceled callers return immediately even if cleanup blocks.
			go func() {
				res := <-waiter
				res.release()
			}()
		}
		return dedicatedBinding{}, messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, ctx.Err(), "store", p.name, "topic", topic)
	}
}

func (p *valkeyPubSub) runDedicate() {
	for {
		client, cancel := p.client.Dedicate()
		res := dedicatedBinding{dc: client, release: cancel}

		p.mu.Lock()
		if p.closed || len(p.dedicateWaiters) == 0 {
			p.dedicateActive = false
			p.mu.Unlock()
			res.release()
			return
		}
		waiter := p.dedicateWaiters[0]
		p.dedicateWaiters = p.dedicateWaiters[1:]
		keepGoing := len(p.dedicateWaiters) > 0
		if !keepGoing {
			p.dedicateActive = false
		}
		p.mu.Unlock()

		waiter <- res
		if !keepGoing {
			return
		}
	}
}

func removeDedicateWaiter(waiters *[]chan dedicatedBinding, target chan dedicatedBinding) bool {
	list := *waiters
	for i, w := range list {
		if w == target {
			copy(list[i:], list[i+1:])
			list[len(list)-1] = nil
			*waiters = list[:len(list)-1]
			return true
		}
	}
	return false
}

func (p *valkeyPubSub) bindDedicated(ctx context.Context, sub *valkeySubscription) (dedicatedBinding, Error) {
	binding, err := p.acquireDedicated(ctx, sub.topic)
	if err != nil {
		return dedicatedBinding{}, err
	}

	binding.hookDone = binding.dc.SetPubSubHooks(vk.PubSubHooks{
		OnMessage: func(raw vk.PubSubMessage) {
			if sub.ctx.Err() != nil {
				return
			}
			m := messaging.NewMessage("", []byte(raw.Message))
			m.SetContext(sub.ctx)
			// Native Valkey Pub/Sub is at-most-once broadcast; handler errors cannot be nacked on the wire.
			//nolint:errcheck // Fire-and-forget Valkey Pub/Sub delivery
			_ = sub.handler(sub.ctx, m)
		},
	})

	if subErr := binding.dc.Do(ctx, binding.dc.B().Subscribe().Channel(sub.topic).Build()).Error(); subErr != nil {
		releaseDedicated(binding.dc, binding.release)
		return dedicatedBinding{}, messaging.NewMessagingWrappedError(messaging.MessagingSubscribeErrorName, subErr, "store", p.name, "topic", sub.topic)
	}
	return binding, nil
}

func releaseDedicated(dc vk.DedicatedClient, release func()) {
	dc.SetPubSubHooks(vk.PubSubHooks{})
	release()
}

func unsubscribeAndRelease(dc vk.DedicatedClient, release func(), topic string) {
	unsubCtx, unsubCancel := context.WithTimeout(context.Background(), valkeyUnsubscribeTimeout)
	//nolint:errcheck // Best-effort UNSUBSCRIBE during subscription teardown
	_ = dc.Do(unsubCtx, dc.B().Unsubscribe().Channel(topic).Build()).Error()
	unsubCancel()
	releaseDedicated(dc, release)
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
	ackCtx := ctx
	var ackCancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ackCtx, ackCancel = context.WithTimeout(ctx, p.subscribeTimeout)
		defer ackCancel()
	}

	subCtx, subCancel := context.WithCancel(context.Background())
	sub := &valkeySubscription{
		parent:  p,
		handler: handler,
		ctx:     subCtx,
		cancel:  subCancel,
		done:    make(chan struct{}),
		topic:   topic,
	}

	binding, err := p.bindDedicated(ackCtx, sub)
	if err != nil {
		subCancel()
		close(sub.done)
		return nil, err
	}
	sub.dc = binding.dc
	sub.release = binding.release

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		subCancel()
		unsubscribeAndRelease(binding.dc, binding.release, topic)
		close(sub.done)
		return nil, messaging.NewMessagingError(messaging.MessagingClosedErrorName, "valkey pubsub is closed", "store", p.name)
	}
	p.subs[sub] = struct{}{}
	p.mu.Unlock()

	go sub.watch(binding.hookDone)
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
	handler   messaging.HandlerFunc
	ctx       context.Context //nolint:containedctx // Subscription lifetime context shared with callbacks and reconnect supervisor
	dc        vk.DedicatedClient
	release   func()
	cancel    context.CancelFunc
	done      chan struct{}
	topic     string
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
}

func (s *valkeySubscription) Topic() string {
	return s.topic
}

func (s *valkeySubscription) detachCurrent() (dc vk.DedicatedClient, release func()) {
	s.mu.Lock()
	dc = s.dc
	release = s.release
	s.dc = nil
	s.release = nil
	s.mu.Unlock()
	return dc, release
}

func (s *valkeySubscription) closeAndDetach() (dc vk.DedicatedClient, release func()) {
	s.mu.Lock()
	s.closed = true
	dc = s.dc
	release = s.release
	s.dc = nil
	s.release = nil
	s.mu.Unlock()
	return dc, release
}

func (s *valkeySubscription) installCurrent(dc vk.DedicatedClient, release func()) bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.dc = dc
	s.release = release
	s.mu.Unlock()
	return true
}

func (s *valkeySubscription) watch(hookDone <-chan error) {
	defer close(s.done)
	backoff := s.parent.reconnectBase
	maxBackoff := s.parent.reconnectMax

	for {
		select {
		case <-s.ctx.Done():
			return
		//nolint:errcheck // Disconnect reason is ignored; supervisor always attempts reconnect until canceled
		case _, ok := <-hookDone:
			if ok {
				for range hookDone {
				}
			}
		}
		if s.ctx.Err() != nil {
			return
		}

		// Dedicated pipe dropped unexpectedly; release it and resubscribe with bounded backoff.
		if dc, release := s.detachCurrent(); dc != nil {
			releaseDedicated(dc, release)
		}

		for {
			attemptCtx, attemptCancel := context.WithTimeout(s.ctx, s.parent.subscribeTimeout)
			binding, err := s.parent.bindDedicated(attemptCtx, s)
			attemptCancel()
			if err == nil {
				if !s.installCurrent(binding.dc, binding.release) {
					unsubscribeAndRelease(binding.dc, binding.release, s.topic)
					return
				}
				hookDone = binding.hookDone
				backoff = s.parent.reconnectBase
				break
			}
			timer := time.NewTimer(backoff)
			select {
			case <-s.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			backoff = min(backoff*2, maxBackoff)
		}
	}
}

// Close stops future message delivery and releases the dedicated Valkey connection.
// It does not block waiting for the supervisor goroutine so calling Close from inside
// a delivery handler returns immediately without deadlocking.
func (s *valkeySubscription) Close() Error {
	s.closeOnce.Do(func() {
		s.parent.mu.Lock()
		delete(s.parent.subs, s)
		s.parent.mu.Unlock()

		s.cancel()
		if dc, release := s.closeAndDetach(); dc != nil {
			// Run teardown asynchronously so calling Close from inside a Valkey OnMessage handler
			// (which runs on the dedicated reader goroutine) returns immediately without blocking
			// the reader that processes UNSUBSCRIBE / CleanSubscriptions responses.
			go unsubscribeAndRelease(dc, release, s.topic)
		}
	})
	return nil
}
