package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/EvolutionAPI/evo-bot-runtime/internal/testhelpers"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/repository"
	"github.com/redis/go-redis/v9"
)

// Only aggregate shapes are retained. No dispatcher, HTTP client or CRM worker.
func TestSyntheticQuarantineCohort(t *testing.T) {
	const dispatch = "dispatch_outcome_unknown"
	const conflict = "processor_conflict"
	cases := []struct {
		reason       string
		size, copies int
		notified     bool
	}{
		{dispatch, 1, 17, false}, {dispatch, 2, 3, false}, {dispatch, 2, 2, true}, {dispatch, 3, 7, false}, {dispatch, 4, 1, false},
		{conflict, 1, 2, true}, {conflict, 1, 3, false}, {conflict, 2, 7, true}, {conflict, 2, 1, false}, {conflict, 4, 2, true}, {conflict, 9, 1, true},
		{"processor_outcome_unknown", 1, 2, false},
	}
	ctx := context.Background()
	opt := testhelpers.RedisOptions()
	if !strings.HasPrefix(opt.Addr, "127.0.0.1:") && !strings.HasPrefix(opt.Addr, "localhost:") {
		t.Skip("requires local Redis")
	}
	db := redis.NewClient(opt)
	defer db.Close()
	if db.Ping(ctx).Err() != nil {
		t.Skip("local Redis unavailable")
	}
	repo := repository.NewPipelineRepository(db, nil).(repository.DurableRepository)
	count, total := 0, 0
	seed := time.Now().UnixNano()
	for _, tc := range cases {
		for n := 0; n < tc.copies; n++ {
			count++
			total += tc.size
			t.Run(fmt.Sprintf("%02d_%s_%d", count, tc.reason, tc.size), func(t *testing.T) {
				c := seed + int64(count)
				req := request{contact: c, conversation: int64(count)}
				key, _ := req.key()
				event := func(i int) *model.MessageEvent {
					return &model.MessageEvent{ContactID: c, ConversationID: req.conversation, AgentBotID: "synthetic", MessageID: fmt.Sprintf("case-%d-%d", c, i), PostbackURL: "http://example.invalid", MessageContent: "synthetic"}
				}
				const ready = "bot_runtime:durable:v2:ready"
				const quarantine = "bot_runtime:durable:v2:quarantine"
				defer db.ZRem(ctx, ready, key)
				defer db.ZRem(ctx, quarantine, key)
				defer db.Del(ctx, key, key+":lease")
				for i := 0; i <= tc.size; i++ {
					e := event(i)
					defer db.Del(ctx, fmt.Sprintf("%s:receipt:%x", key, sha256.Sum256([]byte(e.AgentBotID+"\x00"+e.MessageID))))
					if i < tc.size {
						if err := repo.AcceptEvent(ctx, e); err != nil {
							t.Fatal(err)
						}
					}
				}
				if _, err := review(ctx, db, req); err == nil {
					t.Fatal("ready work accepted for archive")
				}
				old, err := repo.ClaimTurn(ctx, key, "qa", time.Minute)
				if err != nil || old == nil || len(old.Events) != tc.size {
					t.Fatal("claim failed", err)
				}
				if tc.notified {
					if err := repo.MarkTurnNotified(ctx, old); err != nil {
						t.Fatal(err)
					}
				}
				if tc.reason == dispatch {
					if ok, err := repo.SaveTurnResult(ctx, old, "saved", "test", false); !ok || err != nil {
						t.Fatal("save failed")
					}
				}
				if ok, err := repo.QuarantineTurn(ctx, old, tc.reason); !ok || err != nil {
					t.Fatal("quarantine failed")
				}
				before := db.Get(ctx, key).Val()
				preview, err := review(ctx, db, req)
				if err != nil || before == "" || db.Get(ctx, key).Val() != before {
					t.Fatal("preview failed", err)
				}
				req.approval = strings.TrimPrefix(preview, "preview ")
				defer db.Del(ctx, req.approval)
				if _, err := review(ctx, db, req); err != nil {
					t.Fatal(err)
				}
				if db.Get(ctx, req.approval).Val() != before || db.ZScore(ctx, quarantine, key).Err() != redis.Nil {
					t.Fatal("archive mismatch")
				}
				for i := 0; i < tc.size; i++ {
					if err := repo.AcceptEvent(ctx, event(i)); err != nil {
						t.Fatal(err)
					}
				}
				if db.Exists(ctx, key).Val() != 0 || db.ZScore(ctx, ready, key).Err() != redis.Nil {
					t.Fatal("duplicate queued")
				}
				if err := repo.AcceptEvent(ctx, event(tc.size)); err != nil {
					t.Fatal(err)
				}
				next, err := repo.ClaimTurn(ctx, key, "future", time.Minute)
				if err != nil || next == nil || len(next.Events) != 1 || next.Events[0].MessageID != event(tc.size).MessageID || next.Content != "" || next.FailureNotified || next.Phase != "waiting" {
					t.Fatal("new turn contaminated")
				}
			})
		}
	}
	if count != 48 || total != 92 {
		t.Fatal("wrong cohort")
	}
}
