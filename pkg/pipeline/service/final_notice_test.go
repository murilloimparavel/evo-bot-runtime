package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EvolutionAPI/evo-bot-runtime/internal/testhelpers"
	aiModel "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/model"
	ai "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/service"
	dispatch "github.com/EvolutionAPI/evo-bot-runtime/pkg/dispatch/service"
	"github.com/redis/go-redis/v9"
)

func TestFinalNoticeCRMDownQA(t *testing.T) {
	t.Setenv(aiFailureNoticeEnv, "enabled")
	var requests, calls atomic.Int32
	receipt := "notice:" + stableMessageID([]string{"qa-incident"}) + ":0"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ID    string `json:"runtime_delivery_id"`
			Queue bool   `json:"sofia_queue_recovery"`
		}
		if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.ID != receipt || !payload.Queue {
			t.Error("wrong recovery receipt")
		}
		if requests.Add(1) <= 2 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	}))
	defer srv.Close()
	a := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		calls.Add(1)
		return nil, ai.ErrProcessorDeferred
	}}
	s, repo := testDurableSvc(t, a, &mockDispatchEngine{})
	s.dispatch = dispatch.NewDispatchEngine("local")
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Second)
	defer cancel()
	c := time.Now().UnixNano() % 1000000000000
	e := durableEvent(c, "qa-incident", "Como funciona o estacionamento?")
	e.Metadata = map[string]any{"agent_bot_name": "sofia_orquestradora_crcn", "evoai_crm_event": "message_created"}
	e.PostbackURL = fmt.Sprintf("%s/webhooks/bot_runtime/postback/%d", srv.URL, c)
	if err := s.Process(ctx, e); err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	// Start at the sixth attempt. Earlier backoffs are covered by the exhaustion test.
	cl := redis.NewClient(testhelpers.RedisOptions())
	defer cl.Close()
	defer cl.Del(ctx, key, key+":lease")
	defer cl.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	defer cl.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	if err := cl.Eval(ctx, "local t=cjson.decode(redis.call('GET',KEYS[1])); t.attempts=5;redis.call('SET',KEYS[1],cjson.encode(t));return 1", []string{key}).Err(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		turn, err := repo.ClaimTurn(ctx, key, fmt.Sprint(i), turnLease)
		if err != nil || turn == nil {
			t.Fatal("claim", err)
		}
		if i == 1 {
			if turn.Phase != "dispatch" || !turn.FinalNotice || !turn.QueueRecovery || turn.Attempts != 2 {
				t.Fatal("delivery not persisted")
			}
			s = newDurableService(repo, a, dispatch.NewDispatchEngine("local"))
			defer s.Shutdown(context.Background())
		}
		s.run(turn)
		if i == 0 {
			if cl.ZScore(ctx, "bot_runtime:durable:v2:ready", key).Err() != nil {
				t.Fatal("missing retry")
			}
			if err := cl.Eval(ctx, "local t=cjson.decode(redis.call('GET',KEYS[1])); t.due_at=0;redis.call('SET',KEYS[1],cjson.encode(t));return 1", []string{key}).Err(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if requests.Load() != 3 || calls.Load() != 1 || cl.Exists(ctx, key).Val() != 0 {
		t.Fatal("not recovered exactly once")
	}
}
