package service

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	aiModel "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/model"
	aiService "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/service"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
)

func TestRecovery5386(t *testing.T) {
	for _, status := range []int{503, 429} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Setenv(aiFailureNoticeEnv, "premature outage")
			var attempts, outputs atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if attempts.Add(1) <= 2 {
					w.WriteHeader(status)
					fmt.Fprint(w, `{"error":{"message":"Session is being processed; retry later"}}`)
					return
				}
				fmt.Fprint(w, `{"result":{"artifacts":[{"parts":[{"type":"text","text":"parking answer"}]}]}}`)
			}))
			defer server.Close()
			adapter := aiService.NewAIAdapter(5, 1, 1)
			started := make(chan struct{})
			ai := &mockAIAdapter{callFn: func(ctx context.Context, r *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
				if r.Message == "Oi" {
					close(started)
					<-ctx.Done()
					return &aiModel.NormalizedResponse{Content: "stale"}, nil
				}
				if r.Message != "Oi\n\nComo funciona o estacionamento?" || r.MessageID != stableMessageID([]string{"a", "b"}) {
					t.Errorf("changed batch or context")
				}
				r.OutgoingURL = server.URL + "/api/v1/a2a/test"
				r.ApiKey = "synthetic"
				return adapter.Call(ctx, r)
			}}
			sent := make(chan string, 4)
			dispatch := &mockDispatchEngine{dispatchFn: func(_ context.Context, _, _ int64, text string, _ model.BotConfig, _ bool, _ string) error {
				outputs.Add(1)
				sent <- text
				return nil
			}}
			s, repo := testDurableSvc(t, ai, dispatch)
			c := time.Now().UnixNano() % 1000000000000
			ctx := context.Background()
			defer repo.CancelTurn(ctx, c, c)
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			if err := s.Process(ctx, durableEvent(c, "a", "Oi")); err != nil {
				t.Fatal(err)
			}
			select {
			case <-started:
			case <-time.After(4 * time.Second):
				t.Fatal("no greeting")
			}
			for i := 0; i < 2; i++ {
				if err := s.Process(ctx, durableEvent(c, "b", "Como funciona o estacionamento?")); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case got := <-sent:
				if got != "parking answer" {
					t.Fatalf("unexpected notice or stale reply: %q", got)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("no recovery")
			}
			if outputs.Load() != 1 || attempts.Load() != 3 {
				t.Fatal("unexpected deliveries or attempts")
			}
		})
	}
}

func TestDeferredExhaustionRequestsGuardedQueueOnce(t *testing.T) {
	t.Setenv(aiFailureNoticeEnv, "premature outage")
	var attempts, outputs atomic.Int32
	ai := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		attempts.Add(1)
		return nil, aiService.ErrProcessorDeferred
	}}
	sent := make(chan struct{}, 2)
	dispatch := &mockDispatchEngine{dispatchFn: func(ctx context.Context, _, _ int64, text string, _ model.BotConfig, force bool, _ string) error {
		outputs.Add(1)
		if attempts.Load() != maxDurableAttempts || !aiModel.QueueRecovery(ctx) || force || text != "Recebi sua mensagem. Nossa equipe atende por aqui todos os dias, das 9h às 20h, no horário de Brasília." {
			t.Error("early or unguarded escalation")
		}
		sent <- struct{}{}
		return nil
	}}
	s, repo := testDurableSvc(t, ai, dispatch)
	c := time.Now().UnixNano() % 1000000000000
	ctx := context.Background()
	defer repo.CancelTurn(ctx, c, c)
	e := durableEvent(c, "timeout", "Estacionamento?")
	e.Metadata = map[string]any{"agent_bot_name": "sofia_orquestradora_crcn", "evoai_crm_event": "message_created"}
	if err := s.Process(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sent:
	case <-time.After(80 * time.Second):
		t.Fatal("missing escalation")
	}
	s.Shutdown(ctx)
	if outputs.Load() != 1 {
		t.Fatal("duplicate notice")
	}
}
