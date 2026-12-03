package retryconnect

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/tx0tx/retry/internal/failure"
)

var unavail = connect.NewError(connect.CodeUnavailable, "down")

func TestClassifyWithoutCallInfo(t *testing.T) {
	if got := classify(unavail, nil, connect.CodeUnavailable); got.Class != failure.ClassTransient {
		t.Errorf("Classify = %+v, want transient", got)
	}
	if got := classify(errors.New("plain"), nil, connect.CodeUnavailable); got.Class != failure.ClassTransient {
		t.Errorf("Classify(plain) = %+v, want transient (not a Connect error)", got)
	}
	if got := classify(unavail, nil); got.Class != failure.ClassPermanent {
		t.Errorf("Classify with no retryable codes = %+v, want permanent", got)
	}
}
