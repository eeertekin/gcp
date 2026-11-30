package pubsub_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/eeertekin/gcp/durationpb"
	"github.com/eeertekin/gcp/pubsub"
	"github.com/eeertekin/gcp/pubsub/apiv1/pubsubpb"
	"github.com/eeertekin/gcp/pubsub/pubsubtest"
)

const (
	testTopic = "projects/" + pubsubtest.ProjectID + "/topics/t"
	testDL    = "projects/" + pubsubtest.ProjectID + "/topics/dl"
)

func subPath(id string) string {
	return "projects/" + pubsubtest.ProjectID + "/subscriptions/" + id
}

func TestCreateTopic(t *testing.T) {
	srv, c := pubsubtest.NewServer(t)
	ctx := context.Background()
	admin := c.TopicAdminClient

	got, err := admin.CreateTopic(ctx, &pubsubpb.Topic{Name: testTopic})
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != testTopic || !srv.TopicExists("t") || srv.Calls("create") != 1 {
		t.Fatalf("returned %+v, stored=%v, create calls=%d", got, srv.TopicExists("t"), srv.Calls("create"))
	}
	id, err := c.Publisher("t").Publish(ctx, &pubsub.Message{Data: []byte("x")}).Get(ctx)
	if err != nil || len(srv.Batches("t")) != 1 {
		t.Fatalf("publish to created topic: id=%q err=%v batches=%d", id, err, len(srv.Batches("t")))
	}

	_, err = admin.CreateTopic(ctx, &pubsubpb.Topic{Name: testTopic})
	var apiErr *pubsub.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusConflict || apiErr.Status != "ALREADY_EXISTS" {
		t.Fatalf("duplicate: %v", err)
	}
	if n := srv.Calls("get"); n != 0 {
		t.Fatalf("duplicate without a lost response fetched the topic %d times", n)
	}

	before := srv.Calls("create")
	for _, req := range []*pubsubpb.Topic{nil, {Name: "t"}, {Name: subPath("t")}, {Name: "projects//topics/t"}} {
		if _, err := admin.CreateTopic(ctx, req); err == nil {
			t.Errorf("CreateTopic(%+v): expected error", req)
		}
	}
	if n := srv.Calls("create"); n != before {
		t.Fatalf("invalid names reached the server: %d calls", n-before)
	}
}

func TestCreateTopicRetry(t *testing.T) {
	srv, c := pubsubtest.NewServer(t)
	ctx := context.Background()
	admin := c.TopicAdminClient

	srv.InjectFaults(pubsubtest.Fault{Verb: "create", Status: http.StatusServiceUnavailable, State: "UNAVAILABLE"})
	if _, err := admin.CreateTopic(ctx, &pubsubpb.Topic{Name: testTopic}); err != nil {
		t.Fatal(err)
	}
	if srv.Calls("create") != 2 || srv.Calls("get") != 0 || !srv.TopicExists("t") {
		t.Fatalf("transient: create=%d get=%d stored=%v", srv.Calls("create"), srv.Calls("get"), srv.TopicExists("t"))
	}

	srv.InjectFaults(pubsubtest.Fault{Verb: "create", Drop: true, AfterApply: true})
	got, err := admin.CreateTopic(ctx, &pubsubpb.Topic{Name: testDL})
	if err != nil {
		t.Fatalf("lost response after create: %v", err)
	}
	if got.Name != testDL || srv.Calls("create") != 4 || srv.Calls("get") != 1 {
		t.Fatalf("lost response: returned %+v, create=%d get=%d", got, srv.Calls("create"), srv.Calls("get"))
	}

	srv.InjectFaults(pubsubtest.Fault{Verb: "create", Status: http.StatusTooManyRequests, State: "RESOURCE_EXHAUSTED"})
	_, err = admin.CreateTopic(ctx, &pubsubpb.Topic{Name: testTopic})
	var apiErr *pubsub.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != "ALREADY_EXISTS" || srv.Calls("get") != 1 {
		t.Fatalf("rejected attempt then existing topic: err=%v get=%d", err, srv.Calls("get"))
	}
}

func TestCreateSubscription(t *testing.T) {
	srv, c := pubsubtest.NewServer(t)
	srv.CreateTopic("t")
	srv.CreateTopic("dl")
	ctx := context.Background()
	admin := c.SubscriptionAdminClient

	got, err := admin.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:                  subPath("s"),
		Topic:                 testTopic,
		AckDeadlineSeconds:    30,
		EnableMessageOrdering: true,
		DeadLetterPolicy:      &pubsubpb.DeadLetterPolicy{DeadLetterTopic: testDL},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != subPath("s") || got.Topic != testTopic || got.AckDeadlineSeconds != 30 || !got.EnableMessageOrdering ||
		got.DeadLetterPolicy == nil || got.DeadLetterPolicy.DeadLetterTopic != testDL || got.DeadLetterPolicy.MaxDeliveryAttempts != 5 {
		t.Fatalf("returned %+v (dead letter %+v)", got, got.DeadLetterPolicy)
	}
	topic, cfg, ok := srv.Subscription("s")
	want := pubsubtest.SubscriptionConfig{AckDeadline: 30 * time.Second, DeadLetter: true, DeadLetterTopic: testDL, MaxDeliveryAttempts: 5, EnableMessageOrdering: true, ExpirationTTL: pubsubtest.DefaultExpirationTTL}
	if !ok || topic != "t" || cfg != want {
		t.Fatalf("stored topic=%q cfg=%+v ok=%v", topic, cfg, ok)
	}
	if n := srv.Calls("create"); n != 1 {
		t.Fatalf("create calls = %d", n)
	}

	got, err = admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("plain"), Topic: testTopic})
	if err != nil {
		t.Fatal(err)
	}
	if got.AckDeadlineSeconds != 10 || got.EnableMessageOrdering || got.DeadLetterPolicy != nil {
		t.Fatalf("defaults: %+v", got)
	}
	srv.Publish("t", pubsubtest.Message{Data: []byte("x")})
	if srv.Available("plain") != 1 || srv.Available("s") != 1 {
		t.Fatalf("available plain=%d s=%d", srv.Available("plain"), srv.Available("s"))
	}

	_, err = admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("s"), Topic: testTopic})
	var apiErr *pubsub.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusConflict || apiErr.Status != "ALREADY_EXISTS" {
		t.Fatalf("duplicate: %v", err)
	}
	if n := srv.Calls("get"); n != 0 {
		t.Fatalf("duplicate without a lost response fetched the subscription %d times", n)
	}

	_, err = admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("orphan"), Topic: "projects/" + pubsubtest.ProjectID + "/topics/missing"})
	if !errors.As(err, &apiErr) || apiErr.Status != "NOT_FOUND" {
		t.Fatalf("missing topic: %v", err)
	}
	if _, _, ok := srv.Subscription("orphan"); ok {
		t.Fatal("subscription stored for a missing topic")
	}

	before := srv.Calls("create")
	for _, req := range []*pubsubpb.Subscription{nil, {Name: "s", Topic: testTopic}, {Name: "projects/p/topics/s", Topic: testTopic}} {
		if _, err := admin.CreateSubscription(ctx, req); err == nil {
			t.Errorf("CreateSubscription(%+v): expected error", req)
		}
	}
	if n := srv.Calls("create"); n != before {
		t.Fatalf("invalid names reached the server: %d calls", n-before)
	}
}

func TestCreateSubscriptionExpirationPolicy(t *testing.T) {
	srv, c := pubsubtest.NewServer(t)
	srv.CreateTopic("t")
	ctx := context.Background()
	admin := c.SubscriptionAdminClient

	cases := []struct {
		id     string
		policy *pubsubpb.ExpirationPolicy
		stored time.Duration
	}{
		{"day", &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(24 * time.Hour)}, 24 * time.Hour},
		{"fraction", &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(36*time.Hour + 500*time.Millisecond)}, 36*time.Hour + 500*time.Millisecond},
		{"never", &pubsubpb.ExpirationPolicy{}, 0},
		{"default", nil, pubsubtest.DefaultExpirationTTL},
	}
	for _, tc := range cases {
		got, err := admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath(tc.id), Topic: testTopic, AckDeadlineSeconds: 10, ExpirationPolicy: tc.policy})
		if err != nil {
			t.Fatalf("%s: %v", tc.id, err)
		}
		if _, cfg, _ := srv.Subscription(tc.id); cfg.ExpirationTTL != tc.stored {
			t.Errorf("%s: stored ttl %s, want %s", tc.id, cfg.ExpirationTTL, tc.stored)
		}
		if got.ExpirationPolicy == nil {
			t.Fatalf("%s: returned no expiration policy", tc.id)
		}
		if tc.stored == 0 {
			if got.ExpirationPolicy.Ttl != nil {
				t.Errorf("%s: returned ttl %+v, want nil (never expires)", tc.id, got.ExpirationPolicy.Ttl)
			}
		} else if d := got.ExpirationPolicy.Ttl.AsDuration(); d != tc.stored {
			t.Errorf("%s: returned ttl %s, want %s", tc.id, d, tc.stored)
		}
	}

	_, err := admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("short"), Topic: testTopic,
		ExpirationPolicy: &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(time.Hour)}})
	var apiErr *pubsub.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != "INVALID_ARGUMENT" {
		t.Fatalf("ttl under a day: %v", err)
	}
	if _, _, ok := srv.Subscription("short"); ok {
		t.Fatal("subscription stored with an invalid ttl")
	}
}

func TestCreateSubscriptionRetry(t *testing.T) {
	srv, c := pubsubtest.NewServer(t)
	srv.CreateTopic("t")
	srv.CreateTopic("other")
	ctx := context.Background()
	admin := c.SubscriptionAdminClient

	srv.InjectFaults(pubsubtest.Fault{Verb: "create", Status: http.StatusServiceUnavailable, State: "UNAVAILABLE"})
	if _, err := admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("a"), Topic: testTopic}); err != nil {
		t.Fatal(err)
	}
	if srv.Calls("create") != 2 || srv.Calls("get") != 0 {
		t.Fatalf("transient: create=%d get=%d", srv.Calls("create"), srv.Calls("get"))
	}

	srv.InjectFaults(pubsubtest.Fault{Verb: "create", Drop: true, AfterApply: true})
	got, err := admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("b"), Topic: testTopic, AckDeadlineSeconds: 20})
	if err != nil {
		t.Fatalf("lost response after create: %v", err)
	}
	if got.Name != subPath("b") || got.Topic != testTopic || got.AckDeadlineSeconds != 20 {
		t.Fatalf("lost response after create returned %+v", got)
	}
	if srv.Calls("create") != 4 || srv.Calls("get") != 1 {
		t.Fatalf("lost response: create=%d get=%d", srv.Calls("create"), srv.Calls("get"))
	}

	srv.CreateSubscription("taken", "other", pubsubtest.SubscriptionConfig{})
	srv.InjectFaults(pubsubtest.Fault{Verb: "create", Status: http.StatusServiceUnavailable, State: "UNAVAILABLE"})
	_, err = admin.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subPath("taken"), Topic: testTopic})
	var apiErr *pubsub.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != "ALREADY_EXISTS" {
		t.Fatalf("name taken on another topic: %v", err)
	}
	if topic, _, _ := srv.Subscription("taken"); topic != "other" {
		t.Fatalf("existing subscription moved to %q", topic)
	}
}
