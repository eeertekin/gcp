package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/eeertekin/gcp/durationpb"
	"github.com/eeertekin/gcp/pubsub/apiv1/pubsubpb"
)

type SubscriptionAdminClient struct {
	c *Client
}

type wireSubscription struct {
	Name                  string                `json:"name,omitempty"`
	Topic                 string                `json:"topic,omitempty"`
	AckDeadlineSeconds    int32                 `json:"ackDeadlineSeconds,omitempty"`
	EnableMessageOrdering bool                  `json:"enableMessageOrdering,omitempty"`
	DeadLetterPolicy      *wireDeadLetterPolicy `json:"deadLetterPolicy,omitempty"`
	ExpirationPolicy      *wireExpirationPolicy `json:"expirationPolicy,omitempty"`
}

type wireDeadLetterPolicy struct {
	DeadLetterTopic     string `json:"deadLetterTopic,omitempty"`
	MaxDeliveryAttempts int32  `json:"maxDeliveryAttempts,omitempty"`
}

// wireExpirationPolicy is sent as {} when Ttl is nil, which the service reads
// as "never expire"; omitting the policy entirely means the 31-day default.
type wireExpirationPolicy struct {
	Ttl *wireDuration `json:"ttl,omitempty"`
}

// wireDuration is the protobuf JSON form of a Duration: "86400s", "1.5s".
type wireDuration durationpb.Duration

func (d wireDuration) MarshalJSON() ([]byte, error) {
	s := strconv.FormatInt(d.Seconds, 10)
	if d.Nanos != 0 {
		n := d.Nanos
		if n < 0 {
			n = -n
			if d.Seconds == 0 {
				s = "-0"
			}
		}
		s += "." + strings.TrimRight(fmt.Sprintf("%09d", n), "0")
	}
	return json.Marshal(s + "s")
}

func (d *wireDuration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil || !strings.HasSuffix(s, "s") || strings.ContainsAny(s, "hmuµn") {
		return fmt.Errorf("pubsub: invalid duration %q", s)
	}
	*d = wireDuration(*durationpb.New(v))
	return nil
}

func toWireSubscription(s *pubsubpb.Subscription) wireSubscription {
	w := wireSubscription{
		Name:                  s.Name,
		Topic:                 s.Topic,
		AckDeadlineSeconds:    s.AckDeadlineSeconds,
		EnableMessageOrdering: s.EnableMessageOrdering,
	}
	if p := s.DeadLetterPolicy; p != nil {
		w.DeadLetterPolicy = &wireDeadLetterPolicy{DeadLetterTopic: p.DeadLetterTopic, MaxDeliveryAttempts: p.MaxDeliveryAttempts}
	}
	if p := s.ExpirationPolicy; p != nil {
		w.ExpirationPolicy = &wireExpirationPolicy{}
		if p.Ttl != nil {
			w.ExpirationPolicy.Ttl = (*wireDuration)(p.Ttl)
		}
	}
	return w
}

func (w *wireSubscription) pb() *pubsubpb.Subscription {
	s := &pubsubpb.Subscription{
		Name:                  w.Name,
		Topic:                 w.Topic,
		AckDeadlineSeconds:    w.AckDeadlineSeconds,
		EnableMessageOrdering: w.EnableMessageOrdering,
	}
	if p := w.DeadLetterPolicy; p != nil {
		s.DeadLetterPolicy = &pubsubpb.DeadLetterPolicy{DeadLetterTopic: p.DeadLetterTopic, MaxDeliveryAttempts: p.MaxDeliveryAttempts}
	}
	if p := w.ExpirationPolicy; p != nil {
		s.ExpirationPolicy = &pubsubpb.ExpirationPolicy{}
		if p.Ttl != nil {
			s.ExpirationPolicy.Ttl = (*durationpb.Duration)(p.Ttl)
		}
	}
	return s
}

// CreateSubscription creates req.Name ("projects/P/subscriptions/S") attached
// to req.Topic and returns the subscription as stored by the service.
func (a *SubscriptionAdminClient) CreateSubscription(ctx context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	if req == nil {
		return nil, fmt.Errorf("pubsub: CreateSubscription: nil subscription")
	}
	if !validName(req.Name, "subscriptions") {
		return nil, fmt.Errorf("pubsub: invalid subscription name %q", req.Name)
	}
	var out wireSubscription
	if err := a.c.create(ctx, req.Name, toWireSubscription(req), &out, func() bool { return out.Topic == req.Topic }); err != nil {
		return nil, err
	}
	return out.pb(), nil
}

type TopicAdminClient struct {
	c *Client
}

type wireTopic struct {
	Name string `json:"name,omitempty"`
}

// CreateTopic creates req.Name ("projects/P/topics/T") and returns the topic as
// stored by the service.
func (a *TopicAdminClient) CreateTopic(ctx context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	if req == nil {
		return nil, fmt.Errorf("pubsub: CreateTopic: nil topic")
	}
	if !validName(req.Name, "topics") {
		return nil, fmt.Errorf("pubsub: invalid topic name %q", req.Name)
	}
	var out wireTopic
	if err := a.c.create(ctx, req.Name, wireTopic{Name: req.Name}, &out, func() bool { return true }); err != nil {
		return nil, err
	}
	return &pubsubpb.Topic{Name: out.Name}, nil
}

func validName(name, kind string) bool {
	segs := strings.Split(name, "/")
	return len(segs) == 4 && segs[0] == "projects" && segs[1] != "" && segs[2] == kind && segs[3] != ""
}

// create PUTs a new resource. A retry after a lost response can find the
// resource the earlier attempt created: on ALREADY_EXISTS after an attempt
// that may have been applied, it fetches the resource into out and succeeds
// if matches reports that it is the one requested.
func (c *Client) create(ctx context.Context, name string, in, out any, matches func() bool) error {
	payload, err := json.Marshal(in)
	if err != nil {
		return err
	}
	u := c.url(name, "")
	var maybeApplied bool
	err = c.retry(ctx, func() error {
		err := c.attempt(ctx, http.MethodPut, u, payload, out)
		maybeApplied = maybeApplied || mayHaveApplied(err)
		return err
	})
	if err == nil || !maybeApplied || !alreadyExists(err) {
		return err
	}
	if c.retry(ctx, func() error { return c.attempt(ctx, http.MethodGet, u, nil, out) }) == nil && matches() {
		return nil
	}
	return err
}
