package service

import (
	"context"
	"errors"
	"fmt"
	"github.com/EvolutionAPI/evo-bot-runtime/internal/testhelpers"
	aiService "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/service"
	"github.com/redis/go-redis/v9"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	aiModel "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/model"
	dispatchIface "github.com/EvolutionAPI/evo-bot-runtime/pkg/dispatch/service"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/repository"
)

func durableEvent(c int64, id, text string) *model.MessageEvent {
	return &model.MessageEvent{ContactID: c, ConversationID: c, AgentBotID: "bot", MessageID: id, MessageContent: text, PostbackURL: "http://crm/postback", BotConfig: model.BotConfig{DebounceTime: 0}}
}
func testDurableSvc(t *testing.T, ai *mockAIAdapter, d *mockDispatchEngine) (*durableService, repository.DurableRepository) {
	t.Helper()
	legacy, _ := setupSvcWithAIAndDispatch(t, ai, d)
	repo := legacy.repo.(repository.DurableRepository)
	s := newDurableService(repo, ai, d)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		s.Shutdown(ctx)
	})
	return s, repo
}
func TestDurableWorkerRestoresAcceptedBurstAfterRestart(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	calls := make(chan *aiModel.A2ARequest, 2)
	sent := make(chan string, 2)
	ai := &mockAIAdapter{callFn: func(_ context.Context, r *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		calls <- r
		return &aiModel.NormalizedResponse{Content: "search ready"}, nil
	}}
	d := &mockDispatchEngine{dispatchFn: func(_ context.Context, _, _ int64, content string, _ model.BotConfig, _ bool, _ string) error {
		sent <- content
		return nil
	}}
	before, repo := testDurableSvc(t, ai, d)
	ctx := context.Background()
	defer repo.CancelTurn(ctx, c, c)
	for _, e := range []*model.MessageEvent{durableEvent(c, "values", "values?"), durableEvent(c, "guests", "five adults"), durableEvent(c, "dates", "20/11 to 23/11"), durableEvent(c, "dates", "20/11 to 23/11")} {
		if err := before.Process(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	// No in-memory worker ran on the accepting instance. A different instance
	// discovers and processes all three messages entirely from Redis.
	after := newDurableService(repo, ai, d)
	defer after.Shutdown(ctx)
	if err := after.Start(); err != nil {
		t.Fatal(err)
	}
	competitor := newDurableService(repo, ai, d)
	defer competitor.Shutdown(ctx)
	if err := competitor.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-calls:
		if len(r.SourceMessageIDs) != 3 || r.Message != "values?\n\nfive adults\n\n20/11 to 23/11" {
			t.Fatalf("incomplete burst: %v %q", r.SourceMessageIDs, r.Message)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("accepted events were not recovered")
	}
	select {
	case <-sent:
	case <-time.After(3 * time.Second):
		t.Fatal("not delivered")
	}
	time.Sleep(200 * time.Millisecond)
	if len(calls) != 0 || len(sent) != 0 {
		t.Fatal("multiple replicas executed the same turn")
	}

}
func TestDurableWorkerNewRevisionWaitsForOldCallAndSuppressesOldResult(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	next := make(chan struct{}, 1)
	sent := make(chan string, 2)
	var calls atomic.Int32
	ai := &mockAIAdapter{callFn: func(ctx context.Context, r *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			close(cancelled)
			<-release
			return &aiModel.NormalizedResponse{Content: "stale ask dates"}, nil
		}
		if !strings.Contains(r.Message, "20/11") {
			t.Error("new revision missing dates")
		}
		next <- struct{}{}
		return &aiModel.NormalizedResponse{Content: "fresh answer"}, nil
	}}
	d := &mockDispatchEngine{dispatchFn: func(_ context.Context, _, _ int64, c string, _ model.BotConfig, _ bool, _ string) error {
		sent <- c
		return nil
	}}
	s, repo := testDurableSvc(t, ai, d)
	ctx := context.Background()
	defer repo.CancelTurn(ctx, c, c)
	if err := s.Process(ctx, durableEvent(c, "guests", "five adults")); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first call did not start")
	}
	if err := s.Process(ctx, durableEvent(c, "dates", "20/11 to 23/11")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("stale call not cancelled")
	}
	select {
	case <-next:
		t.Fatal("new revision overlapped old invocation")
	case <-time.After(250 * time.Millisecond):
	}
	close(release)
	select {
	case c := <-sent:
		if c != "fresh answer" {
			t.Fatalf("stale response delivered: %s", c)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("fresh turn not delivered")
	}
}
func TestDurableWorkerQuarantinesUncertainDispatch(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	var aiCalls, dispatchCalls atomic.Int32
	ai := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		aiCalls.Add(1)
		return &aiModel.NormalizedResponse{Content: "persisted answer"}, nil
	}}
	d := &mockDispatchEngine{dispatchFn: func(context.Context, int64, int64, string, model.BotConfig, bool, string) error {
		dispatchCalls.Add(1)
		return errors.New("lost HTTP acknowledgement")
	}}
	s, _ := testDurableSvc(t, ai, d)
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	ctx := context.Background()
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	if err := s.Process(ctx, durableEvent(c, "hello", "hello")); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err() != nil {
		time.Sleep(20 * time.Millisecond)
	}
	if client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err() != nil {
		t.Fatal("dispatch not quarantined")
	}
	if aiCalls.Load() != 1 || dispatchCalls.Load() != 1 {
		t.Fatalf("AI=%d dispatch=%d", aiCalls.Load(), dispatchCalls.Load())
	}
	if !strings.Contains(client.Get(ctx, key).Val(), "persisted answer") {
		t.Fatal("saved response lost")
	}
}

func TestDurableProductionConstructorRejectsUndrainedLegacyWork(t *testing.T) {
	ai := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		t.Fatal("must not process legacy state implicitly")
		return nil, nil
	}}
	d := &mockDispatchEngine{dispatchFn: func(context.Context, int64, int64, string, model.BotConfig, bool, string) error { return nil }}
	legacy, _ := setupSvcWithAIAndDispatch(t, ai, d)
	c := time.Now().UnixNano() % 1000000000000
	ctx := context.Background()
	if err := legacy.repo.SetState(ctx, c, c, &model.PipelineState{Stage: model.StageIncoming}); err != nil {
		t.Fatal(err)
	}
	defer legacy.repo.ClearState(ctx, c, c)
	production := NewPipelineService(legacy.repo, legacy.debounce, ai, d)
	defer production.Shutdown(ctx)
	if err := production.Start(); err == nil || !strings.Contains(err.Error(), "drain legacy") {
		t.Fatalf("unsafe cutover accepted: %v", err)
	}
}

func TestDurableRejectedTurnDoesNotRetry(t *testing.T) {
	for _, reason := range []error{dispatchIface.ErrStaleTurn, dispatchIface.ErrInternalReply} {
		t.Run(reason.Error(), func(t *testing.T) { checkRejectedTurn(t, reason) })
	}
}

func checkRejectedTurn(t *testing.T, reason error) {
	t.Helper()
	c := time.Now().UnixNano() % 1000000000000
	var calls atomic.Int32
	ai := &mockAIAdapter{callFn: func(_ context.Context, _ *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		return &aiModel.NormalizedResponse{Content: "handoff", TerminalHandoff: true}, nil
	}}
	dispatched := make(chan struct{}, 1)
	d := &mockDispatchEngine{dispatchFn: func(_ context.Context, _, _ int64, _ string, _ model.BotConfig, _ bool, _ string) error {
		calls.Add(1)
		dispatched <- struct{}{}
		return reason
	}}
	svc, repo := testDurableSvc(t, ai, d)
	defer repo.CancelTurn(context.Background(), c, c)
	if err := svc.Process(context.Background(), durableEvent(c, "stale-handoff", "help")); err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-dispatched:
	case <-time.After(3 * time.Second):
		t.Fatal("not dispatched")
	}
	time.Sleep(1500 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("rejected turn retried %d times", calls.Load())
	}
}

func TestAIFailureReasonUsesSafeDiagnosticCategories(t *testing.T) {
	cases := []struct {
		err      error
		response *aiModel.NormalizedResponse
		want     string
	}{
		{nil, nil, "empty_response"},
		{nil, &aiModel.NormalizedResponse{}, "invalid_response"},
		{errors.New("pipeline.ai.knowledge_pilot_unavailable"), nil, "knowledge_pilot_unavailable"},
		{errors.New("pipeline.ai.http: secret-url-and-token"), nil, "processor_network_error"},
		{errors.New("pipeline.ai.status: unexpected 503 from AI Processor"), nil, "processor_http_503"},
		{errors.New("sensitive-customer-data"), nil, "unclassified_error"},
	}
	for _, tc := range cases {
		if got := aiFailureReason(tc.err, tc.response); got != tc.want {
			t.Fatalf("got %q, want %q", got, tc.want)
		}
	}
}

func TestProcessorConflictStopsDurableRetries(t *testing.T) {
	for _, cause := range []error{aiService.ErrProcessorConflict, aiService.ErrProcessorUnauthorized, aiService.ErrProcessorPermanent} {
		t.Run(cause.Error(), func(t *testing.T) {
			c := time.Now().UnixNano() % 1000000000000
			var calls atomic.Int32
			ai := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
				calls.Add(1)
				return nil, cause
			}}
			dispatch := &mockDispatchEngine{dispatchFn: func(context.Context, int64, int64, string, model.BotConfig, bool, string) error { return nil }}
			svc, _ := testDurableSvc(t, ai, dispatch)
			client := redis.NewClient(testhelpers.RedisOptions())
			defer client.Close()
			ctx := context.Background()
			key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
			defer client.Del(ctx, key, key+":lease")
			defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
			defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
			if err := svc.Process(ctx, durableEvent(c, "conflict", "message")); err != nil {
				t.Fatal(err)
			}
			if err := svc.Start(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err() == nil {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err() != nil {
				t.Fatal("turn not quarantined")
			}
			time.Sleep(250 * time.Millisecond)
			if calls.Load() != 1 {
				t.Fatalf("unexpected calls: %d", calls.Load())
			}
		})
	}
}

func TestAmbiguousProcessorOutcomeStopsDurableRetries(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	var calls atomic.Int32
	ai := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		calls.Add(1)
		return nil, aiService.ErrAmbiguous
	}}
	dispatch := &mockDispatchEngine{dispatchFn: func(context.Context, int64, int64, string, model.BotConfig, bool, string) error { return nil }}
	svc, _ := testDurableSvc(t, ai, dispatch)
	client := redis.NewClient(testhelpers.RedisOptions())
	defer client.Close()
	ctx := context.Background()
	key := fmt.Sprintf("bot_runtime:durable:v2:%d:%d", c, c)
	defer client.Del(ctx, key, key+":lease")
	defer client.ZRem(ctx, "bot_runtime:durable:v2:quarantine", key)
	defer client.ZRem(ctx, "bot_runtime:durable:v2:ready", key)
	if err := svc.Process(ctx, durableEvent(c, "conflict", "message")); err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err() == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if client.ZScore(ctx, "bot_runtime:durable:v2:quarantine", key).Err() != nil {
		t.Fatal("turn not quarantined")
	}
	time.Sleep(250 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("unexpected calls: %d", calls.Load())
	}
}

func TestSofiaWindow(t *testing.T) {
	e := durableEvent(1, "id", "Oi!")
	e.BotConfig.DebounceTime = 30
	check := func(w int) {
		t.Helper()
		if got := textWindow(*e); got != w {
			t.Fatalf("got %d want %d", got, w)
		}
	}
	check(30)
	e.Metadata = map[string]any{"agent_bot_name": "sofia_orquestradora_crcn", "evoai_crm_event": "message_created"}
	check(4)
	e.MessageContent = "Oi, queria cotar"
	check(10)
	e.Attachments = []model.Attachment{{FileType: "audio"}}
	check(30)
	e.Attachments = nil
	e.BotConfig.DebounceTime = 0
	check(0)
	e.BotConfig.DebounceTime = 30
	e.Metadata["evoai_crm_event"] = "inactivity_action"
	check(30)
}

func TestSofiaGreetingDurableSingleReply(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	ctx := context.Background()
	var calls, sends atomic.Int32
	sent := make(chan time.Duration, 2)
	start := time.Now()
	ai := &mockAIAdapter{callFn: func(_ context.Context, r *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		calls.Add(1)
		return &aiModel.NormalizedResponse{Content: "Olá! Como posso te ajudar hoje?"}, nil
	}}
	d := &mockDispatchEngine{dispatchFn: func(_ context.Context, _, _ int64, _ string, _ model.BotConfig, _ bool, _ string) error {
		sends.Add(1)
		sent <- time.Since(start)
		return nil
	}}
	svc, repo := testDurableSvc(t, ai, d)
	defer repo.CancelTurn(ctx, c, c)
	e := durableEvent(c, "greeting", "oi")
	e.Metadata = map[string]any{"agent_bot_name": "sofia_orquestradora_crcn", "evoai_crm_event": "message_created"}
	e.BotConfig.DebounceTime = 30
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := svc.Process(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case elapsed := <-sent:
		t.Logf("local dispatch %s", elapsed)
		if elapsed < 3900*time.Millisecond {
			t.Fatal("did not group")
		}
	case <-time.After(8 * time.Second):
		t.Fatal("late greeting")
	}
	if err := svc.Process(ctx, e); err != nil {
		t.Fatal(err)
	}
	if e.BotConfig.DebounceTime != 30 || calls.Load() != 1 || sends.Load() != 1 {
		t.Fatal("mutated event or repeated dispatch")
	}
}

func TestBusyProcessorWaitsForSameRequestWithoutNotice(t *testing.T) {
	var calls, outputs atomic.Int32
	c := time.Now().UnixNano() % 1000000000000
	delivered := make(chan string, 2)
	ai := &mockAIAdapter{callFn: func(_ context.Context, req *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		if req.MessageID != stableMessageID([]string{"busy"}) {
			t.Error("identity changed")
		}
		if calls.Add(1) == 1 {
			return nil, aiService.ErrProcessorInProgress
		}
		return &aiModel.NormalizedResponse{Content: "cached answer"}, nil
	}}
	d := &mockDispatchEngine{dispatchFn: func(_ context.Context, _, _ int64, content string, _ model.BotConfig, _ bool, _ string) error {
		outputs.Add(1)
		delivered <- content
		return nil
	}}
	svc, _ := testDurableSvc(t, ai, d)
	if err := svc.Process(context.Background(), durableEvent(c, "busy", "message")); err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-delivered:
		if got != "cached answer" || calls.Load() != 2 || outputs.Load() != 1 {
			t.Fatalf("unexpected output %q", got)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("missing recovery")
	}
}

func TestSofiaBlockedReplyRecoveredOnce(t *testing.T) {
	c := time.Now().UnixNano() % 1000000000000
	var calls, sends atomic.Int32
	ai := &mockAIAdapter{callFn: func(context.Context, *aiModel.A2ARequest) (*aiModel.NormalizedResponse, error) {
		calls.Add(1)
		return &aiModel.NormalizedResponse{Content: "A equipe humana está conduzindo o atendimento. Não enviar novas mensagens ao hóspede."}, nil
	}}
	sent := make(chan string, 3)
	d := &mockDispatchEngine{dispatchFn: func(ctx context.Context, _, _ int64, content string, _ model.BotConfig, force bool, _ string) error {
		if force || aiModel.QueueRecovery(ctx) {
			t.Error("unexpected human handoff")
		}
		sends.Add(1)
		sent <- content
		return nil
	}}
	svc, repo := testDurableSvc(t, ai, d)
	ctx := context.Background()
	defer repo.CancelTurn(ctx, c, c)
	e := durableEvent(c, "voucher", "Meu voucher não chegou")
	e.Metadata = map[string]any{"agent_bot_name": "sofia_orquestradora_crcn", "evoai_crm_event": "message_created"}
	for i := 0; i < 2; i++ {
		if err := svc.Process(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-sent:
		if !strings.Contains(msg, "código da reserva") || strings.Contains(msg, "equipe humana") {
			t.Fatal(msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing safe reply")
	}
	if err := svc.Process(ctx, e); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sent:
		t.Fatal("duplicate")
	case <-time.After(500 * time.Millisecond):
	}
	if calls.Load() != 1 || sends.Load() != 1 {
		t.Fatal("unexpected retry")
	}
}
