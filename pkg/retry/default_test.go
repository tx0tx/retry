package retry

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

// replaceDefault gives a test its own default policy and restores the real one afterwards.
func replaceDefault(t *testing.T, p *Policy) {
	t.Helper()
	old := defaultPolicy
	defaultPolicy = p
	t.Cleanup(func() { defaultPolicy = old })
}

func TestDoUsesTheDefaultPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replaceDefault(t, New())
		calls := 0
		v, err := Do(t.Context(), func(context.Context) (string, error) {
			calls++
			if calls < 3 {
				return "", errBoom
			}
			return "ok", nil
		})
		if v != "ok" || err != nil || calls != 3 {
			t.Errorf("got (%q, %v) after %d calls, want (\"ok\", nil) after 3", v, err, calls)
		}
	})
}

func TestDoSharesOneBudgetAcrossCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replaceDefault(t, New(Attempts(2)))
		failing := func(context.Context) (int, error) { return 0, errBoom }
		denied := false
		for range 40 { // each failing call spends a token on its retry and earns a tenth back
			if _, err := Do(t.Context(), failing); errors.Is(err, ErrBudget) {
				denied = true
				break
			}
		}
		if !denied {
			t.Fatal("the shared budget never refused a retry")
		}
		// A different caller, a different dependency, the same budget: its first retry is refused too.
		other := 0
		_, err := Do(t.Context(), func(context.Context) (int, error) { other++; return 0, errBoom })
		if !errors.Is(err, ErrBudget) || other != 1 {
			t.Errorf("another caller: err = %v after %d calls, want the spent budget to refuse its retry after 1", err, other)
		}
	})
}

func TestADedicatedPolicyKeepsItsOwnBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replaceDefault(t, New(Attempts(2)))
		for range 40 {
			_, _ = Do(t.Context(), func(context.Context) (int, error) { return 0, errBoom })
		}
		own := New(Attempts(2))
		calls := 0
		_, err := DoWith(t.Context(), own, func(context.Context) (int, error) { calls++; return 0, errBoom })
		if errors.Is(err, ErrBudget) || calls != 2 {
			t.Errorf("err = %v after %d calls, want a fresh budget: 2 calls, none refused", err, calls)
		}
	})
}
