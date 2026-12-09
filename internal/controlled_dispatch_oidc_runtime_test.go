package internal

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPilotRuntimePendingBounded(t *testing.T) {
	m, _, _, _ := storeFixture(t)
	calls := 0
	now := time.Unix(1800000000, 0)
	h := newPilotRuntimeHandler(m, "sha256:"+strings.Repeat("a", 64), func(context.Context) (*pilotOIDCVerifier, error) {
		calls++
		t.Fatal("acquire while unbound")
		return nil, nil
	}, nil, func() time.Time { return now })
	for i := 0; i < 13; i++ {
		req := httptest.NewRequest("POST", "https://fixture.invalid/v1/actions/controlled-dispatch/oidc", nil)
		req.Header.Set("Authorization", "Bearer synthetic-not-a-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		want := 503
		if i == 12 {
			want = 403
		}
		if w.Code != want {
			t.Fatalf("attempt=%d status=%d", i, w.Code)
		}
	}
	for _, path := range []string{"/v1/actions/orgs/owner/runners/jitconfig", "/healthz"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "https://fixture.invalid"+path, nil))
		if w.Code != 403 {
			t.Fatal("unbound route")
		}
	}
	if calls != 0 {
		t.Fatal("network before binding")
	}
}
