package pubsubpb

import "github.com/eeertekin/gcp/durationpb"

type Topic struct {
	Name string
}

type Subscription struct {
	Name                  string
	Topic                 string
	AckDeadlineSeconds    int32
	EnableMessageOrdering bool
	DeadLetterPolicy      *DeadLetterPolicy
	ExpirationPolicy      *ExpirationPolicy
}

// ExpirationPolicy with a nil Ttl never expires. A nil
// Subscription.ExpirationPolicy gets the service default of 31 days.
type ExpirationPolicy struct {
	Ttl *durationpb.Duration
}

type DeadLetterPolicy struct {
	DeadLetterTopic     string
	MaxDeliveryAttempts int32
}
