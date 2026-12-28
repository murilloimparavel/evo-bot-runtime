package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/EvolutionAPI/evo-bot-runtime/internal/testhelpers"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/repository"
	"github.com/redis/go-redis/v9"
)

func TestReviewRequiresExactPreview(t *testing.T) {
	ctx := context.Background()
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	if client.Ping(ctx).Err() != nil {
		t.Skip("test Redis required")
	}
	c := time.Now().UnixNano() % 1000000000000
	req := request{contact: c, conversation: c}
	key, _ := req.key()
	r := repository.NewPipelineRepository(client, nil).(repository.DurableRepository)
	e := &model.MessageEvent{ContactID: c, ConversationID: c, AgentBotID: "bot", MessageID: fmt.Sprint(c), MessageContent: "sensitive", PostbackURL: "http://test.invalid"}
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, key, "test", time.Minute)
	if err != nil || turn == nil {
		t.Fatal("claim failed")
	}
	if ok, err := r.QuarantineTurn(ctx, turn, "processor_conflict"); !ok || err != nil {
		t.Fatal("quarantine failed")
	}
	preview, err := review(ctx, client, req)
	if err != nil || !strings.HasPrefix(preview, "preview ") || strings.Contains(preview, "sensitive") {
		t.Fatal("invalid preview")
	}
	req.approval = "wrong"
	if _, err := review(ctx, client, req); err == nil || client.Exists(ctx, key).Val() != 1 {
		t.Fatal("wrong confirmation accepted")
	}
	req.approval = strings.TrimPrefix(preview, "preview ")
	defer client.Del(ctx, req.approval)
	if result, err := review(ctx, client, req); err != nil || result != "archived "+req.approval {
		t.Fatal("archive failed", err)
	}
	if _, err := review(ctx, client, req); err == nil {
		t.Fatal("repeat must fail")
	}
	if client.ZScore(ctx, "bot_runtime:durable:v2:ready", key).Err() != redis.Nil {
		t.Fatal("enqueued old work")
	}
}
