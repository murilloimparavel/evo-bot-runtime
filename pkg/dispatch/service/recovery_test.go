package service

import (
	"context"
	"encoding/json"
	"errors"
	aiModel "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/model"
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

func TestQueueReceiptOutage(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req postbackRequest
		if json.NewDecoder(r.Body).Decode(&req) != nil || !req.QueueRecovery || req.RuntimeDeliveryID != "same:0" {
			t.Error("invalid receipt")
		}
		if attempts.Add(1) <= 2 {
			w.WriteHeader(503)
		}
	}))
	defer srv.Close()
	ctx := WithDelivery(context.Background(), "same", func(context.Context) error { return nil })
	ctx = WithSourceMessages(aiModel.WithQueueRecovery(ctx, true), []string{"id"}, "bot")
	d := NewDispatchEngine("test").(*dispatchEngineImpl)
	send := func() error {
		return d.sendPart(ctx, srv.URL+"/webhooks/bot_runtime/postback/42", "reply", nil, false, "", "0")
	}
	if !errors.Is(send(), ErrQueuePostbackUnavailable) || send() != nil || attempts.Load() != 3 {
		t.Fatal("expected durable resume")
	}
}
