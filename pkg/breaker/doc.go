// Package breaker will hold the circuit breaker stage.
//
// TODO: not implemented yet. The stage implements resilience.Stage (see the "Writing a stage" section of that
// package) and keeps its state machine as a pure step(now, event) function. Its local rejection, ErrOpen,
// should implement failure.Adviser with ClassPermanent so a retry stage does not retry into an open breaker,
// and count only outcomes that say something about the backend (not failure.Advice.Benign, not caller
// cancellations).
package breaker
