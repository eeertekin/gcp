package pubsub

import "time"

func SetLeaseForTest(s *Subscriber, d time.Duration) {
	s.lease = d
}

func SetPullTimeoutForTest(d time.Duration) func() {
	old := pullTimeout
	pullTimeout = d
	return func() { pullTimeout = old }
}
