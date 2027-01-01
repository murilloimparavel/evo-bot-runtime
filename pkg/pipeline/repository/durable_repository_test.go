package repository_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/EvolutionAPI/evo-bot-runtime/internal/testhelpers"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/repository"
	"github.com/redis/go-redis/v9"
)

func durableRepo(t *testing.T) repository.DurableRepository {
	t.Helper()
	r, done := setupTestRepo(t)
	t.Cleanup(done)
	return r.(repository.DurableRepository)
}
func eventFor(c int64, id, text string) *model.MessageEvent {
	return &model.MessageEvent{ContactID: c, ConversationID: c, AgentBotID: "bot", MessageID: id, MessageContent: text, PostbackURL: "http://crm/postback", ApiKey: "private-test-token", BotConfig: model.BotConfig{DebounceTime: 0}}
}
func TestDurableAcceptDeduplicatesAndRetainsCompleteEvents(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	r := durableRepo(t)
	ctx := context.Background()
	e := eventFor(c, "msg-a", "five adults")
	defer r.CancelTurn(ctx, e.ContactID, e.ConversationID)
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c), "owner", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if turn == nil {
		t.Fatal("accepted event is not recoverable")
	}
	if len(turn.Events) != 1 || turn.Events[0].ApiKey != e.ApiKey || turn.Events[0].MessageContent != e.MessageContent {
		t.Fatalf("event was not durably and uniquely recorded: count %d", len(turn.Events))
	}
	if ok, err := r.CompleteTurn(ctx, turn); err != nil || !ok {
		t.Fatalf("complete %v %v", ok, err)
	}
	// Completed receipt survives cleanup of payload. Lost HTTP acknowledgement
	// followed by CRM retry must not resurrect an already delivered turn.
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	if turn, err := r.ClaimTurn(ctx, turn.Key, "replay", time.Second); err != nil || turn != nil {
		t.Fatalf("completed event was replayed: %v %v", turn, err)
	}
}
func TestDurableNewEventFencesOldOwner(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	r := durableRepo(t)
	ctx := context.Background()
	e := eventFor(c, "first", "five adults")
	defer r.CancelTurn(ctx, e.ContactID, e.ConversationID)
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	// The key contains only numeric tenant-independent identifiers, never content.
	old, err := r.ClaimTurn(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c), "old", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if old == nil {
		t.Fatal("missing first event")
	}
	if err := r.MarkTurnNotified(ctx, old); err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptEvent(ctx, eventFor(c, "dates", "20/11 to 23/11")); err != nil {
		t.Fatal(err)
	}
	if ok, err := r.SaveTurnResult(ctx, old, "ask dates", "", false); err != nil || ok {
		t.Fatalf("stale save accepted: %v %v", ok, err)
	}
	if ok, err := r.CompleteTurn(ctx, old); err != nil || ok {
		t.Fatalf("stale cleanup accepted: %v %v", ok, err)
	}
	if ok, err := r.RenewTurn(ctx, old, time.Second); err != nil || ok {
		t.Fatalf("stale lease renewed: %v %v", ok, err)
	}
	_ = r.ReleaseTurn(ctx, old)
	next, err := r.ClaimTurn(ctx, old.Key, "next", time.Second)
	if err != nil || next == nil {
		t.Fatalf("new event disappeared: %v", err)
	}
	if next.FailureNotified {
		t.Fatal("new revision inherited old failure notice flag")
	}
	if len(next.Events) != 2 || next.Events[1].MessageContent != "20/11 to 23/11" {
		t.Fatalf("incomplete next generation: %+v", next)
	}
}
func TestDurableExpiredLeaseRecoversSavedResponse(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	r := durableRepo(t)
	ctx := context.Background()
	e := eventFor(c, "msg", "hello")
	defer r.CancelTurn(ctx, e.ContactID, e.ConversationID)
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	first, err := r.ClaimTurn(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c), "crashed", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if first == nil {
		t.Fatal("missing event")
	}
	ok, err := r.SaveTurnResult(ctx, first, "saved response", "proof", true)
	if err != nil || !ok {
		t.Fatal(err)
	}
	// Simulate the failed worker releasing its retry lease; claim is atomic, so
	// another worker cannot own the same turn until it becomes eligible.
	if v, err := r.ClaimTurn(ctx, first.Key, "too-early", time.Second); err != nil || v != nil {
		t.Fatal("live lease was stolen")
	}
	if err := r.RetryTurn(ctx, first, 0); err != nil {
		t.Fatal(err)
	}
	_ = r.ReleaseTurn(ctx, first)
	recovered, err := r.ClaimTurn(ctx, first.Key, "recovered", time.Second)
	if err != nil || recovered == nil {
		t.Fatal("turn not recovered")
	}
	if recovered.Phase != "dispatch" || recovered.Content != "saved response" || !recovered.TerminalHandoff || recovered.Provenance != "proof" {
		t.Fatalf("response not preserved: %+v", recovered)
	}
	if ok, _ := r.CompleteTurn(ctx, first); ok {
		t.Fatal("old token cleaned recovered turn")
	}
}

func TestDurableRoundTripPreservesLargeContactID(t *testing.T) {
	const contactID int64 = 979840692712911069
	const conversationID int64 = 4746
	r := durableRepo(t)
	ctx := context.Background()
	e := eventFor(contactID, fmt.Sprintf("large-%d", time.Now().UnixNano()), "hello")
	e.ConversationID = conversationID
	e.Metadata = map[string]any{"large": json.Number("979840692712911069")}
	defer r.CancelTurn(ctx, contactID, conversationID)
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", contactID, conversationID), "large-owner", time.Second)
	if err != nil || turn == nil {
		t.Fatalf("claim: %v", err)
	}
	if len(turn.Events) != 1 || turn.Events[0].ContactID != contactID || turn.Events[0].Metadata["large"] != json.Number("979840692712911069") {
		t.Fatal("contact identity changed")
	}
	if ok, err := r.CompleteTurn(ctx, turn); err != nil || !ok {
		t.Fatalf("complete: %v %v", ok, err)
	}
}

func TestLegacyPendingTurnBlocksNewEventsWithoutChangingOldData(t *testing.T) {
	r := durableRepo(t)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	e := eventFor(c, "legacy-block", "new message")
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	legacyKey := fmt.Sprintf("bot_runtime:durable:%d:%d", c, c)
	defer client.Del(ctx, legacyKey)
	if err := client.Set(ctx, legacyKey, "legacy-data", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptEvent(ctx, e); !errors.Is(err, repository.ErrLegacyTurnPending) {
		t.Fatalf("expected legacy block, got %v", err)
	}
	if got := client.Get(ctx, legacyKey).Val(); got != "legacy-data" {
		t.Fatal("legacy turn changed")
	}
	if n := client.Exists(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)).Val(); n != 0 {
		t.Fatal("new turn created")
	}
}

func TestCorruptTurnIsQuarantinedWithoutDiscardingPayload(t *testing.T) {
	r := durableRepo(t)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	if err := client.Set(ctx, key, "{bad-json", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, "bot_runtime:durable:v2:ready", redis.Z{Score: 0, Member: key}).Err(); err != nil {
		t.Fatal(err)
	}
	if turn, err := r.ClaimTurn(ctx, key, "owner", time.Second); err == nil || turn != nil {
		t.Fatal("invalid turn accepted")
	}
	if got := client.Get(ctx, key).Val(); got != "{bad-json" {
		t.Fatal("quarantined payload lost")
	}
	if err := client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err(); err != nil {
		t.Fatal("turn not quarantined")
	}
	if err := r.AcceptEvent(ctx, eventFor(c, "after-quarantine", "new message")); !errors.Is(err, repository.ErrTurnQuarantined) {
		t.Fatalf("expected quarantine block, got %v", err)
	}
}

func TestMissingAttemptsIsQuarantinedBeforeLease(t *testing.T) {
	r := durableRepo(t)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	raw := fmt.Sprintf(`{"key":%q,"events":[],"revision":1,"due_at":0}`, key)
	if err := client.Set(ctx, key, raw, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, "bot_runtime:durable:v2:ready", redis.Z{Score: 0, Member: key}).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ClaimTurn(ctx, key, "owner", time.Second); err == nil {
		t.Fatal("invalid turn accepted")
	}
	if client.Exists(ctx, key+":lease").Val() != 0 {
		t.Fatal("invalid turn acquired lease")
	}
	if client.Get(ctx, key).Val() != raw {
		t.Fatal("payload changed")
	}
	if err := client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err(); err != nil {
		t.Fatal("turn not quarantined")
	}
}

func TestCorruptTurnWithActiveOwnerIsNotQuarantinedByAnotherWorker(t *testing.T) {
	r := durableRepo(t)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	if err := client.Set(ctx, key, "{bad-json", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, key+":lease", "active-owner", time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	if turn, err := r.ClaimTurn(ctx, key, "other", time.Second); err != nil || turn != nil {
		t.Fatalf("active owner was disturbed: %v", err)
	}
	if err := client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err(); err != redis.Nil {
		t.Fatal("active turn quarantined")
	}
	if client.Get(ctx, key+":lease").Val() != "active-owner" {
		t.Fatal("active lease changed")
	}
}

func TestExpiredLeaseCannotSaveOrComplete(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	r := durableRepo(t)
	ctx := context.Background()
	e := eventFor(c, "expired", "hello")
	defer r.CancelTurn(ctx, c, c)
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c), "old", 20*time.Millisecond)
	if err != nil || turn == nil {
		t.Fatal("missing turn", err)
	}
	time.Sleep(50 * time.Millisecond)
	if ok, err := r.SaveTurnResult(ctx, turn, "response", "", false); err != nil || ok {
		t.Fatalf("expired owner saved: %v %v", ok, err)
	}
	if ok, err := r.CompleteTurn(ctx, turn); err != nil || ok {
		t.Fatalf("expired owner completed: %v %v", ok, err)
	}
}

func TestQuarantineTurnPreservesPayloadAndRejectsNewEvents(t *testing.T) {
	r := durableRepo(t)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	if err := r.AcceptEvent(ctx, eventFor(c, "first", "message")); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, key, "owner", time.Minute)
	if err != nil || turn == nil {
		t.Fatalf("claim: %v", err)
	}
	if ok, err := r.QuarantineTurn(ctx, turn, "processor_conflict"); err != nil || !ok {
		t.Fatalf("quarantine: %v %v", ok, err)
	}
	if _, err := client.ZScore(ctx, "bot_runtime:durable:v2:ready", key).Result(); err != redis.Nil {
		t.Fatalf("still scheduled: %v", err)
	}
	if client.Get(ctx, key).Val() == "" {
		t.Fatal("payload lost")
	}
	if err := r.AcceptEvent(ctx, eventFor(c, "second", "new")); !errors.Is(err, repository.ErrTurnQuarantined) {
		t.Fatalf("expected blocked turn: %v", err)
	}
}

func TestReviewQuarantineDefaultsToPreviewAndArchivesWithoutLosingDedup(t *testing.T) {
	r := durableRepo(t)
	reviewer := r.(repository.QuarantineReviewer)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	first := eventFor(c, "review-old", "kept old")
	if err := r.AcceptEvent(ctx, first); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, key, "review-owner", time.Minute)
	if err != nil || turn == nil {
		t.Fatalf("claim: %v", err)
	}
	if ok, err := r.QuarantineTurn(ctx, turn, "manual_review"); err != nil || !ok {
		t.Fatalf("quarantine: %v %v", ok, err)
	}
	raw := client.Get(ctx, key).Val()
	archive, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, false)
	if err != nil || archive == "" {
		t.Fatalf("preview: %q %v", archive, err)
	}
	if client.Get(ctx, key).Val() != raw || client.Exists(ctx, archive).Val() != 0 {
		t.Fatal("preview changed data")
	}
	if _, err := reviewer.ReviewQuarantinedTurn(ctx, key, "stale", true); !errors.Is(err, repository.ErrReviewPreconditionFailed) {
		t.Fatalf("stale CAS accepted: %v", err)
	}
	client.Set(ctx, key+":lease", "busy", time.Minute)
	if _, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, true); !errors.Is(err, repository.ErrReviewPreconditionFailed) {
		t.Fatal("active owner ignored")
	}
	client.Del(ctx, key+":lease")
	client.Set(ctx, key, raw+" ", 0)
	if _, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, true); !errors.Is(err, repository.ErrReviewPreconditionFailed) {
		t.Fatal("updated state was archived")
	}
	client.Set(ctx, key, raw, 0)
	gotArchive, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, true)
	if err != nil || gotArchive != archive {
		t.Fatalf("apply: %q %v", gotArchive, err)
	}
	if client.Get(ctx, archive).Val() != raw || client.Exists(ctx, key).Val() != 0 {
		t.Fatal("archive did not preserve turn")
	}
	if err := r.AcceptEvent(ctx, first); err != nil {
		t.Fatalf("old receipt was not deduplicated: %v", err)
	}
	if err := r.AcceptEvent(ctx, eventFor(c, "review-new", "future event")); err != nil {
		t.Fatalf("new event blocked: %v", err)
	}
	newTurn, err := r.ClaimTurn(ctx, key, "new-owner", time.Second)
	if err != nil || newTurn == nil {
		t.Fatalf("future turn: %v", err)
	}
	if len(newTurn.Events) != 1 || newTurn.Events[0].MessageID != "review-new" {
		t.Fatalf("old event replayed or lost: %#v", newTurn.Events)
	}
	if err := client.Del(ctx, archive).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestReviewLegacyTurnAllowsFutureEventsAfterArchive(t *testing.T) {
	r := durableRepo(t)
	reviewer := r.(repository.QuarantineReviewer)
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	key := fmt.Sprintf("bot_runtime:durable:%d:%d", c, c)
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	defer client.Del(ctx, key, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c))
	old := eventFor(c, "legacy-old", "synthetic")
	data, _ := json.Marshal(map[string]any{"events": []*model.MessageEvent{old}})
	raw := string(data)
	receipt := fmt.Sprintf("%s:receipt:%x", key, sha256.Sum256([]byte(old.AgentBotID+"\x00"+old.MessageID)))
	defer client.Del(ctx, receipt)
	const ready = "bot_runtime:durable:ready"
	client.ZAdd(ctx, ready, redis.Z{Member: key, Score: 1})
	defer client.ZRem(ctx, ready, key)
	if err := client.Set(ctx, key, raw, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, false); !errors.Is(err, repository.ErrReviewPreconditionFailed) {
		t.Fatal("missing receipt was accepted")
	}
	client.Set(ctx, receipt, "1", 0)
	archive, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, false)
	if err != nil || archive == "" {
		t.Fatalf("preview: %q %v", archive, err)
	}
	if _, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, true); err != nil {
		t.Fatal(err)
	}
	if client.ZScore(ctx, ready, key).Err() != redis.Nil {
		t.Fatal("legacy queue member retained")
	}
	if !errors.Is(r.AcceptEvent(ctx, old), repository.ErrLegacyTurnPending) {
		t.Fatal("old legacy event accepted")
	}
	if client.Get(ctx, archive).Val() != raw {
		t.Fatal("legacy payload not archived")
	}
	if err := r.AcceptEvent(ctx, eventFor(c, "legacy-future", "new event")); err != nil {
		t.Fatalf("future event blocked: %v", err)
	}
	if err := client.Del(ctx, archive).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestResolvedCycleIsolatedFromQuarantine(t *testing.T) {
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	r := durableRepo(t)
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	q := "bot_runtime:durable:v2:quarantine"
	if err := r.AcceptEvent(ctx, eventFor(c, "old", "old")); err != nil {
		t.Fatal(err)
	}
	first, err := r.ClaimTurn(ctx, key, "owner", time.Minute)
	if err != nil || first == nil {
		t.Fatal(err)
	}
	if ok, err := r.QuarantineTurn(ctx, first, "processor_outcome_unknown"); !ok || err != nil {
		t.Fatal(err)
	}
	frozen := client.Get(ctx, key).Val()
	ms := time.Now().UnixMilli() - 5000
	defer func() {
		for _, k := range []string{key, fmt.Sprintf("%s:cycle:%d", key, ms), fmt.Sprintf("%s:cycle:%d", key, ms+20)} {
			client.ZRem(ctx, q, k)
			client.ZRem(ctx, "bot_runtime:durable:v2:ready", k)
			client.Del(ctx, k, k+":current", k+":lease")
		}
	}()
	client.ZAdd(ctx, q, redis.Z{Member: key, Score: float64(ms - 1)})
	incoming := func(id string, at int64) *model.MessageEvent {
		e := eventFor(c, id, "new")
		e.Resolution = &model.ResolutionBoundary{ResolvedMS: at, ReceivedMS: ms + 100}
		return e
	}
	for _, at := range []int64{0, ms - 1, ms + 100, ms + 101} {
		if !errors.Is(r.AcceptEvent(ctx, incoming("unsafe", at)), repository.ErrTurnQuarantined) {
			t.Fatal("invalid boundary accepted", at)
		}
	}
	if err := r.CancelTurn(ctx, c, c); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 20)
	for i := 0; i < 20; i++ {
		go func() { results <- r.AcceptEvent(ctx, incoming("new", ms)) }()
	}
	for i := 0; i < 20; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if err := r.AcceptEvent(ctx, incoming("old", ms)); err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptEvent(ctx, incoming("next", ms)); err != nil {
		t.Fatal(err)
	}
	cycle := fmt.Sprintf("%s:cycle:%d", key, ms)
	turn, err := r.ClaimTurn(ctx, cycle, "owner2", time.Minute)
	if err != nil || turn == nil || len(turn.Events) != 2 || turn.Events[0].MessageID != "new" || turn.Events[1].MessageID != "next" {
		t.Fatal("missing or duplicated event", err)
	}
	if ok, err := r.QuarantineTurn(ctx, turn, "processor_outcome_unknown"); !ok || err != nil {
		t.Fatal(err)
	}
	if !errors.Is(r.AcceptEvent(ctx, incoming("same", ms)), repository.ErrTurnQuarantined) {
		t.Fatal("same cycle bypassed quarantine")
	}
	if _, err := r.(repository.QuarantineReviewer).ReviewQuarantinedTurn(ctx, cycle, client.Get(ctx, cycle).Val(), false); err != nil {
		t.Fatal(err)
	}
	client.ZAdd(ctx, q, redis.Z{Member: cycle, Score: float64(ms + 10)})
	if err := r.AcceptEvent(ctx, incoming("third", ms+20)); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(r.AcceptEvent(ctx, incoming("late", ms)), repository.ErrTurnQuarantined) {
		t.Fatal("late arrival accepted")
	}
	if client.Get(ctx, key).Val() != frozen || client.ZScore(ctx, q, key).Val() != float64(ms-1) {
		t.Fatal("old quarantine changed")
	}
	if got, err := r.ClaimTurn(ctx, key, "forbidden", time.Minute); err != nil || got != nil {
		t.Fatal("old payload claimed", err)
	}
}

func TestRecoveryDurableExpiredLeaseRecoversSavedResponse(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	r := durableRepo(t)
	ctx := context.Background()
	e := eventFor(c, "msg", "hello")
	defer r.CancelTurn(ctx, e.ContactID, e.ConversationID)
	if err := r.AcceptEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	first, err := r.ClaimTurn(ctx, fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c), "crashed", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if first == nil {
		t.Fatal("missing event")
	}
	first.QueueRecovery = true
	ok, err := r.SaveTurnResult(ctx, first, "saved response", "proof", false)
	if err != nil || !ok {
		t.Fatal(err)
	}
	// Simulate the failed worker releasing its retry lease; claim is atomic, so
	// another worker cannot own the same turn until it becomes eligible.
	if v, err := r.ClaimTurn(ctx, first.Key, "too-early", time.Second); err != nil || v != nil {
		t.Fatal("live lease was stolen")
	}
	if err := r.RetryTurn(ctx, first, 0); err != nil {
		t.Fatal(err)
	}
	_ = r.ReleaseTurn(ctx, first)
	recovered, err := r.ClaimTurn(ctx, first.Key, "recovered", time.Second)
	if err != nil || recovered == nil {
		t.Fatal("turn not recovered")
	}
	if recovered.Phase != "dispatch" || recovered.Content != "saved response" || recovered.TerminalHandoff || !recovered.QueueRecovery || recovered.Provenance != "proof" {
		t.Fatalf("response not preserved: %+v", recovered)
	}
	if ok, _ := r.CompleteTurn(ctx, first); ok {
		t.Fatal("old token cleaned recovered turn")
	}
}

func TestSofia3054FreshInputIsolation(t *testing.T) {
	ctx := context.Background()
	c := time.Now().UnixNano() % 1000000000000
	r := durableRepo(t)
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	q := "bot_runtime:durable:v2:quarantine"
	ms := time.Now().UnixMilli() - 5000
	fresh := func(id string, when int64) *model.MessageEvent {
		e := eventFor(c, id, "nova entrada")
		e.Resolution = &model.ResolutionBoundary{ReceivedMS: when}
		e.Metadata = map[string]any{"agent_bot_name": "sofia_orquestradora_crcn", "evoai_crm_event": "message_created"}
		return e
	}
	if err := r.AcceptEvent(ctx, fresh("old", ms-100)); err != nil {
		t.Fatal(err)
	}
	old, err := r.ClaimTurn(ctx, key, "first", time.Minute)
	if err != nil || old == nil {
		t.Fatal(err)
	}
	if ok, err := r.QuarantineTurn(ctx, old, "processor_outcome_unknown"); !ok || err != nil {
		t.Fatal(err)
	}
	client.ZAdd(ctx, q, redis.Z{Member: key, Score: float64(ms)})
	frozen := client.Get(ctx, key).Val()
	cycle := fmt.Sprintf("%s:cycle:%d", key, ms)
	defer func() {
		client.ZRem(ctx, q, key, cycle)
		client.ZRem(ctx, "bot_runtime:durable:v2:ready", cycle)
		client.Del(ctx, key, key+":current", key+":live", cycle, cycle+":lease")
	}()
	for _, when := range []int64{ms - 1, ms, time.Now().UnixMilli() + 60000} {
		if !errors.Is(r.AcceptEvent(ctx, fresh("unsafe", when)), repository.ErrTurnQuarantined) {
			t.Fatal("unsafe boundary accepted")
		}
	}
	other := fresh("foreign", ms+1)
	other.Metadata = nil
	if !errors.Is(r.AcceptEvent(ctx, other), repository.ErrTurnQuarantined) {
		t.Fatal("missing scope accepted")
	}
	results := make(chan error, 10)
	for i := 0; i < 10; i++ {
		go func() { results <- r.AcceptEvent(ctx, fresh("new", ms+100)) }()
	}
	for i := 0; i < 10; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if !errors.Is(r.AcceptEvent(ctx, fresh("late", ms-2)), repository.ErrTurnQuarantined) {
		t.Fatal("stale event joined new turn")
	}
	if err := r.AcceptEvent(ctx, fresh("more", ms+200)); err != nil {
		t.Fatal(err)
	}
	turn, err := r.ClaimTurn(ctx, cycle, "next", time.Minute)
	if err != nil || turn == nil || len(turn.Events) != 2 || turn.Events[0].MessageID != "new" || turn.Events[1].MessageID != "more" {
		t.Fatal("wrong batch", err)
	}
	if client.Get(ctx, key).Val() != frozen || client.ZScore(ctx, q, key).Val() != float64(ms) {
		t.Fatal("modified quarantine")
	}
	if ok, err := r.CompleteTurn(ctx, turn); !ok || err != nil {
		t.Fatal(err)
	}
	if err := r.AcceptEvent(ctx, fresh("next", ms+300)); err != nil {
		t.Fatal(err)
	}
}
