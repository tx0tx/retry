// Package bulkhead will hold the concurrency limiter stage with a bounded queue.
//
// TODO: not implemented yet. The stage implements resilience.Stage; its local rejection, ErrFull, should
// implement failure.Adviser with ClassPermanent and be reported with the resilience.Rejected event.
package bulkhead
