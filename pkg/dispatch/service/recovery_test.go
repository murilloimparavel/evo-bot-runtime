package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRecoverOnlyGuardedCRMPart(t *testing.T) {
	for _, tc := range []struct {
		name               string
		status             int
		superseded, legacy bool
		want               int32
	}{
		{"lost acknowledgement", 502, false, false, 2}, {"stale ownership", 503, true, false, 1}, {"no receipt", 500, false, true, 1}, {"auth", 401, false, false, 1}, {"conflict", 409, false, false, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, guards, created atomic.Int32
			seen := map[string]bool{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body postbackRequest
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if !tc.legacy && (body.RuntimeDeliveryID != "batch:0" || body.Content != "reply" || len(body.SourceMessageIDs) != 1) {
					t.Error("changed request")
				}
				if !seen[body.RuntimeDeliveryID] {
					created.Add(1)
					seen[body.RuntimeDeliveryID] = true
				}
				if calls.Add(1) == 1 {
					w.WriteHeader(tc.status)
				}
			}))
			defer srv.Close()
			ctx := context.Background()
			if !tc.legacy {
				ctx = WithDelivery(ctx, "batch", func(context.Context) error {
					if guards.Add(1) > 1 && tc.superseded {
						return errors.New("superseded")
					}
					return nil
				})
				ctx = WithSourceMessages(ctx, []string{"id"}, "bot")
			}
			d := NewDispatchEngine("test").(*dispatchEngineImpl)
			err := d.sendPart(ctx, srv.URL+"/webhooks/bot_runtime/postback/42", "reply", nil, false, "", "0")
			if calls.Load() != tc.want || created.Load() != 1 || (err == nil) != (tc.want == 2) {
				t.Fatalf("attempts=%d creations=%d err=%v", calls.Load(), created.Load(), err)
			}
		})
	}
}
