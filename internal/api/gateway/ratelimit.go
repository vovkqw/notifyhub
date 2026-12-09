package gateway

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	rateLimitIdleTTL         = 10 * time.Minute
	rateLimitCleanupInterval = time.Minute
)

// keyedRateLimiter keeps one token bucket per API key in process memory.
// This is intentionally single-instance: with N replicas, each process
// enforces its own limit, so a shared store is needed for a cluster-wide cap.
type keyedRateLimiter struct {
	mu          sync.Mutex
	buckets     map[string]*keyedBucket
	limit       rate.Limit
	burst       int
	lastCleanup time.Time
}

type keyedBucket struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

func newKeyedRateLimiter(rps float64, burst int) *keyedRateLimiter {
	return &keyedRateLimiter{
		buckets:     make(map[string]*keyedBucket),
		limit:       rate.Limit(rps),
		burst:       burst,
		lastCleanup: time.Now(),
	}
}

// allow consumes one token for the given key. The empty key shares a single
// bucket so unauthenticated callers cannot allocate unlimited limiters.
func (l *keyedRateLimiter) allow(key string, now time.Time) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Sub(l.lastCleanup) >= rateLimitCleanupInterval {
		for candidate, bucket := range l.buckets {
			if now.Sub(bucket.lastSeen) > rateLimitIdleTTL {
				delete(l.buckets, candidate)
			}
		}
		l.lastCleanup = now
	}

	bucket, ok := l.buckets[key]
	if !ok {
		bucket = &keyedBucket{limiter: rate.NewLimiter(l.limit, l.burst)}
		l.buckets[key] = bucket
	}
	bucket.lastSeen = now

	reservation := bucket.limiter.ReserveN(now, 1)
	if !reservation.OK() {
		return false, time.Second
	}
	delay := reservation.DelayFrom(now)
	if delay > 0 {
		reservation.CancelAt(now)
		return false, delay
	}
	return true, 0
}
