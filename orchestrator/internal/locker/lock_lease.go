// helmrunner/lock_lease.go
package locker

import (
	"context"
	"time"

	coordclient "k8s.io/client-go/kubernetes/typed/coordination/v1"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordv1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
)

type LeaseLocker struct {
	inner *LeaseLock
}

// NewLeaseLocker creates a new LeaseLocker with constructor injection
// This constructor is used by go-ioc for dependency injection with "lease" qualifier
func NewLeaseLocker(cli coordv1.CoordinationV1Interface, ns, name, identity string, dur time.Duration) *LeaseLocker {
	return &LeaseLocker{
		inner: &LeaseLock{
			Client:     cli,
			Namespace:  ns,
			Name:       name,
			Identity:   identity,
			Duration:   dur,
			RetryEvery: 300 * time.Millisecond,
		},
	}
}

func (l *LeaseLocker) Acquire(ctx context.Context) error { return l.inner.Acquire(ctx) }
func (l *LeaseLocker) Release(ctx context.Context) error { return l.inner.Release(ctx) }

// LeaseLock provides a small distributed mutex using a Kubernetes Lease.
// Typical use:
//
//	ll := &LeaseLock{Client: coordCli, Namespace: "orchestrator-coord", Name: "admission-lock", Identity: myPodID, Duration: 30*time.Second}
//	if err := ll.Acquire(ctx); err != nil { ... }
//	defer ll.Release(ctx)
//	// critical section...
type LeaseLock struct {
	Client     coordclient.CoordinationV1Interface
	Namespace  string
	Name       string
	Identity   string        // unique per holder (hostname or UUID)
	Duration   time.Duration // how long the lock remains valid if not renewed
	RetryEvery time.Duration // retry cadence when contending/failing
}

// Acquire blocks until this Identity holds the lease or ctx is canceled.
// It will create the Lease if it does not exist, and will "steal" it only
// if it is expired (RenewTime + LeaseDurationSeconds < now).
func (ll *LeaseLock) Acquire(ctx context.Context) error {
	if ll.RetryEvery <= 0 {
		ll.RetryEvery = 300 * time.Millisecond
	}
	sec := int32(ll.Duration.Round(time.Second) / time.Second)
	if sec <= 0 {
		sec = 15
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		now := time.Now()
		lease, err := ll.Client.Leases(ll.Namespace).Get(ctx, ll.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			// Try to create and acquire
			acq := metav1.MicroTime{Time: now}
			renew := metav1.MicroTime{Time: now}
			holder := ll.Identity
			newLease := &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: ll.Name},
				Spec: coordinationv1.LeaseSpec{
					HolderIdentity:       &holder,
					AcquireTime:          &acq,
					RenewTime:            &renew,
					LeaseDurationSeconds: &sec,
				},
			}
			if _, err := ll.Client.Leases(ll.Namespace).Create(ctx, newLease, metav1.CreateOptions{}); err == nil {
				return nil // acquired
			}
			// Small backoff to avoid hot loop on creation races
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(ll.RetryEvery):
				continue
			}
		}
		if err != nil {
			// transient error; retry
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(ll.RetryEvery):
				continue
			}
		}

		// Try to renew/claim if expired or already ours
		if ll.canTake(lease, now) {
			upd := lease.DeepCopy()
			nowMicro := metav1.MicroTime{Time: now}
			upd.Spec.HolderIdentity = &ll.Identity
			if upd.Spec.AcquireTime == nil {
				upd.Spec.AcquireTime = &nowMicro
			}
			upd.Spec.RenewTime = &nowMicro
			upd.Spec.LeaseDurationSeconds = &sec

			if _, err := ll.Client.Leases(ll.Namespace).Update(ctx, upd, metav1.UpdateOptions{}); err == nil {
				return nil // acquired/renewed
			}
		}

		// Someone else holds a non-expired lease; wait and retry
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(ll.RetryEvery):
		}
	}
}

// Renew updates RenewTime while we hold the lease.
// It is optional if your critical section is shorter than Duration.
func (ll *LeaseLock) Renew(ctx context.Context) error {
	lease, err := ll.Client.Leases(ll.Namespace).Get(ctx, ll.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != ll.Identity {
		// No longer ours; treat as success (nothing to renew)
		return nil
	}
	upd := lease.DeepCopy()
	now := metav1.MicroTime{Time: time.Now()}
	upd.Spec.RenewTime = &now
	_, err = ll.Client.Leases(ll.Namespace).Update(ctx, upd, metav1.UpdateOptions{})
	return err
}

// Release deletes the Lease if we are the current holder.
// You can also skip calling Release and let the lease expire.
func (ll *LeaseLock) Release(ctx context.Context) error {
	lease, err := ll.Client.Leases(ll.Namespace).Get(ctx, ll.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == ll.Identity {
		return ll.Client.Leases(ll.Namespace).Delete(ctx, ll.Name, metav1.DeleteOptions{})
	}
	return nil
}

// canTake returns true if the lease is expired or already held by us.
func (ll *LeaseLock) canTake(lease *coordinationv1.Lease, now time.Time) bool {
	// already ours
	if lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == ll.Identity {
		return true
	}
	// missing fields => treat as expired / reclaimable
	if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return true
	}
	ttl := time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second
	return lease.Spec.RenewTime.Time.Add(ttl).Before(now)
}
