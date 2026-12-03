// Package hedge will hold the hedging stage.
//
// TODO: not implemented yet. The stage implements resilience.Stage with Description.Multiplier > 1, marks the
// attempts it starts with Attempt.Nest and sets Attempt.Hedged, requires a budget.Budget and an Idempotent
// attestation, and caps concurrent attempts at 3. Concurrent attempts run the same Op, so Pipeline.Do keeps the
// first successful result.
package hedge
