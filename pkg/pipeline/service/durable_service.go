package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	brtErrors "github.com/EvolutionAPI/evo-bot-runtime/internal/errors"
	aiModel "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/model"
	aiIface "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/service"
	dispatchIface "github.com/EvolutionAPI/evo-bot-runtime/pkg/dispatch/service"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/repository"
)

const turnLease = 30 * time.Second

// durableService stores every accepted event before scheduling work. All replicas
// compete through Redis compare-and-set leases; memory is only an optimization.
type durableService struct {
	repo     repository.DurableRepository
	legacy   repository.PipelineRepository
	ai       aiIface.AIAdapter
	dispatch dispatchIface.DispatchEngine
	ctx      context.Context
	cancel   context.CancelFunc
	once     sync.Once
	wg       sync.WaitGroup
	slots    chan struct{}
}

func newDurableService(repo repository.DurableRepository, ai aiIface.AIAdapter, d dispatchIface.DispatchEngine) *durableService {
	ctx, cancel := context.WithCancel(context.Background())
	return &durableService{repo: repo, ai: ai, dispatch: d, ctx: ctx, cancel: cancel, slots: make(chan struct{}, 32)}
}
func (s *durableService) Process(ctx context.Context, e *model.MessageEvent) error {
	if err := e.Validate(); err != nil {
		return err
	}
	// No goroutine or lock acquisition occurs before this durable commit.
	event := *e
	event.BotConfig.DebounceTime = textWindow(event)
	return s.repo.AcceptEvent(ctx, &event)
}

// Preserve shorter configured windows, media processing and non-customer events.
func textWindow(e model.MessageEvent) int {
	wait := e.BotConfig.DebounceTime
	if e.Metadata["agent_bot_name"] != "sofia_orquestradora_crcn" || e.Metadata["evoai_crm_event"] != "message_created" || len(e.Attachments) > 0 || e.ResponseNotice != "" {
		return wait
	}
	text := strings.ToLower(strings.Trim(strings.TrimSpace(e.MessageContent), "!.,? "))
	switch text {
	case "":
		return wait
	case "oi", "olá", "ola", "bom dia", "boa tarde", "boa noite":
		return min(wait, 4)
	default:
		return min(wait, 10)
	}
}
func (s *durableService) Start() error {
	// Legacy buffers cannot be reconstructed losslessly once old code has
	// discarded their delivery config. Require an explicit drain before cutover.
	if s.legacy != nil {
		pairs, err := s.legacy.ScanStates(s.ctx, 1)
		if err != nil {
			return fmt.Errorf("legacy state check failed: %w", err)
		}
		if len(pairs) > 0 {
			return fmt.Errorf("legacy pipeline work exists; drain legacy runtime before durable cutover")
		}
	}
	// Fail startup when the shared queue is unavailable, rather than accepting work
	// that this process cannot discover. Subsequent outages retain pending jobs.
	if _, err := s.repo.ReadyTurns(s.ctx, 1); err != nil {
		return err
	}
	s.once.Do(func() { s.wg.Add(1); go s.poll() })
	return nil
}
func (s *durableService) poll() {
	defer s.wg.Done()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-tick.C:
		}
		keys, err := s.repo.ReadyTurns(s.ctx, 64)
		if err != nil {
			slog.Error("pipeline.queue.scan_failed")
			continue
		}
		for _, key := range keys {
			select {
			case s.slots <- struct{}{}:
			default:
				continue
			}
			tokenBytes := make([]byte, 16)
			if _, err := rand.Read(tokenBytes); err != nil {
				<-s.slots
				continue
			}
			claimCtx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			t, err := s.repo.ClaimTurn(claimCtx, key, hex.EncodeToString(tokenBytes), turnLease)
			cancel()
			if err != nil {
				digest := sha256.Sum256([]byte(key))
				slog.Error("pipeline.turn.claim_failed", "turn_fingerprint", hex.EncodeToString(digest[:8]), "error", err)
				<-s.slots
				continue
			}
			if t == nil {
				<-s.slots
				continue
			}
			s.wg.Add(1)
			go func(t *repository.DurableTurn) { defer s.wg.Done(); defer func() { <-s.slots }(); s.run(t) }(t)
		}
	}
}
func (s *durableService) run(t *repository.DurableTurn) {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	// Keep the execution lease until the old call has actually returned, even
	// after a new revision cancels it. A new worker cannot run the same session
	// concurrently merely because a newer event has arrived.
	heartbeatCtx, stopHeartbeat := context.WithCancel(s.ctx)
	renewed := make(chan struct{})
	defer func() {
		stopHeartbeat()
		<-renewed
		c, done := cleanupCtx()
		defer done()
		_ = s.repo.ReleaseTurn(c, t)
	}()
	go func() {
		defer close(renewed)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-tick.C:
				c, done := context.WithTimeout(heartbeatCtx, 5*time.Second)
				current, err := s.repo.RenewTurn(c, t, turnLease)
				done()
				if err != nil {
					slog.Error("pipeline.turn.lease_renew_failed", "revision", t.Revision)
					cancel()
					return
				}
				if !current {
					cancel()
				}
			}
		}
	}()
	defer func() {
		if recover() != nil {
			slog.Error("pipeline.turn.panic", "revision", t.Revision)
			s.retry(t)
		}
	}()
	if len(t.Events) == 0 {
		slog.Error("pipeline.turn.empty")
		s.retry(t)
		return
	}
	last := t.Events[len(t.Events)-1]
	ids := make([]string, 0, len(t.Events))
	texts := make([]string, 0, len(t.Events))
	var atts []aiModel.Attachment
	for _, e := range t.Events {
		ids = append(ids, e.MessageID)
		if e.MessageContent != "" {
			texts = append(texts, e.MessageContent)
		}
		for _, a := range e.Attachments {
			atts = append(atts, aiModel.Attachment{URL: a.URL, ContentType: a.ContentType, FileType: a.FileType})
		}
	}
	sortedIDs := append([]string(nil), ids...)
	sort.Strings(sortedIDs)
	batchID := stableMessageID(sortedIDs)
	batchRef := telemetryRef(batchID)
	for _, sourceID := range ids {
		slog.Info("pipeline.turn.started", "event", "sofia.turn", "reason", "started", "batch_ref", batchRef, "source_ref", telemetryRef(sourceID), "revision", t.Revision, "attempt", t.Attempts)
	}
	if t.Phase != "dispatch" {
		response, err := s.ai.Call(ctx, &aiModel.A2ARequest{OutgoingURL: last.OutgoingURL, ContactID: last.ContactID, ConversationID: last.ConversationID, MessageID: batchID, SourceMessageIDs: ids, AgentBotID: last.AgentBotID, ApiKey: last.ApiKey, Message: strings.Join(texts, "\n\n"), Metadata: last.Metadata, Attachments: atts})
		if err != nil || response == nil || !validAIResponse(response.Content) {
			if errors.Is(err, aiIface.ErrAmbiguous) {
				s.quarantine(t, "processor_outcome_unknown")
				return
			}
			// The processor explicitly owns this same ID. Wait without sending
			// an outage notice. Payload conflicts and expired claims remain terminal.
			if errors.Is(err, aiIface.ErrProcessorInProgress) && t.Attempts < 3 {
				slog.Info("sofia.processor_wait", "batch_ref", batchRef, "attempt", t.Attempts)
				s.retry(t)
				return
			}
			if errors.Is(err, aiIface.ErrProcessorConflict) || errors.Is(err, aiIface.ErrProcessorInProgress) {
				s.quarantine(t, "processor_conflict")
				return
			}
			if errors.Is(err, aiIface.ErrProcessorUnauthorized) {
				s.quarantine(t, "processor_unauthorized")
				return
			}
			if errors.Is(err, aiIface.ErrProcessorPermanent) {
				s.quarantine(t, "processor_http_permanent")
				return
			}
			slog.Warn("pipeline.turn.ai_failed", "batch_ref", batchRef, "revision", t.Revision, "reason", aiFailureReason(err, response))
			// A retry is still responsible for the reply. Only a terminal
			// failure may produce a separate, idempotent notice.
			if t.Attempts >= maxDurableAttempts {
				s.failureNotice(ctx, t, last, batchID, err)
			}
			s.retry(t)
			return
		}
		t.Content = appendResponseNotice(response.Content, last.ResponseNotice)
		t.QueueRecovery = response.QueueRecovery && !response.TerminalHandoff
		t.Provenance = response.KnowledgeProvenance
		t.TerminalHandoff = response.TerminalHandoff
	}
	// Filter before persistence and recheck old persisted results on restart.
	// Use the original delivery guard, source IDs and idempotency key exactly once.
	if last.Metadata["agent_bot_name"] == "sofia_orquestradora_crcn" && last.Metadata["evoai_crm_event"] == "message_created" {
		if safe, blocked := dispatchIface.SofiaPublicReply(t.Content, strings.Join(texts, " "), t.TerminalHandoff, t.QueueRecovery); blocked {
			if t.Provenance != "" {
				s.quarantine(t, "protected_reply_blocked")
				return
			}
			slog.Warn("sofia.public_reply_recovered", "batch_ref", batchRef, "revision", t.Revision)
			t.Content = safe
		}
	}
	if t.Phase != "dispatch" {
		c, done := cleanupCtx()
		ok, err := s.repo.SaveTurnResult(c, t, t.Content, t.Provenance, t.TerminalHandoff)
		done()
		if err != nil {
			slog.Error("pipeline.turn.result_save_failed", "batch_ref", batchRef, "revision", t.Revision)
			s.quarantine(t, "result_save_unknown")
			return
		}
		if !ok {
			return
		}
		t.Phase = "dispatch"
	}
	dispatchCtx := aiModel.WithResponseProvenance(ctx, t.Provenance)
	dispatchCtx = aiModel.WithQueueRecovery(dispatchCtx, t.QueueRecovery)
	dispatchCtx = dispatchIface.WithDelivery(dispatchCtx, batchID, func(ctx context.Context) error {
		ok, err := s.repo.RenewTurn(ctx, t, turnLease)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("turn superseded")
		}
		return nil
	})
	// The CRM uses these source IDs to reject delivery after a newer customer
	// turn supersedes this response. Include them for ordinary replies too.
	dispatchCtx = dispatchIface.WithSourceMessages(dispatchCtx, ids, last.AgentBotID)
	if err := s.dispatch.Dispatch(dispatchCtx, last.ContactID, last.ConversationID, t.Content, last.BotConfig, t.TerminalHandoff, last.PostbackURL); err != nil {
		if errors.Is(err, dispatchIface.ErrStaleTurn) || errors.Is(err, dispatchIface.ErrInternalReply) {
			if errors.Is(err, dispatchIface.ErrInternalReply) {
				slog.Warn("sofia.internal_reply_blocked", "batch_ref", batchRef, "revision", t.Revision)
			} else {
				slog.Info("pipeline.turn.stale_response_discarded", "batch_ref", batchRef, "revision", t.Revision)
			}
			c, done := cleanupCtx()
			_, completeErr := s.repo.CompleteTurn(c, t)
			done()
			if completeErr != nil {
				s.retry(t)
			}
			return
		}
		if t.QueueRecovery && errors.Is(err, dispatchIface.ErrQueuePostbackUnavailable) {
			// Resume the persisted dispatch with the same receipt. Never regenerate the turn.
			s.retry(t)
			return
		}
		slog.Warn("pipeline.turn.dispatch_failed", "batch_ref", batchRef, "revision", t.Revision, "attempt", t.Attempts)
		s.quarantine(t, "dispatch_outcome_unknown")
		return
	}
	c, done := cleanupCtx()
	ok, err := s.repo.CompleteTurn(c, t)
	done()
	if err != nil {
		s.quarantine(t, "completion_outcome_unknown")
		return
	}
	if ok {
		slog.Info("pipeline.turn.completed", "event", "sofia.turn", "reason", "completed", "batch_ref", batchRef, "revision", t.Revision)
	}
}

// aiFailureReason returns fixed labels only. Raw errors can contain URLs or credentials.
func aiFailureReason(err error, response *aiModel.NormalizedResponse) string {
	if err == nil {
		if response == nil {
			return "empty_response"
		}
		return "invalid_response"
	}
	if errors.Is(err, brtErrors.ErrAITimeout) || errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, brtErrors.ErrPipelineCancelled) || errors.Is(err, context.Canceled) {
		return "cancelled"
	}
	text := err.Error()
	var status int
	if _, scanErr := fmt.Sscanf(text, "pipeline.ai.status: unexpected %d from AI Processor", &status); scanErr == nil && status >= 100 && status <= 599 {
		return fmt.Sprintf("processor_http_%d", status)
	}
	for _, item := range []struct{ prefix, reason string }{
		{"pipeline.ai.knowledge_pilot_unavailable", "knowledge_pilot_unavailable"},
		{"pipeline.ai.knowledge_context_unavailable", "knowledge_context_unavailable"},
		{"pipeline.ai.knowledge_grant_unavailable", "knowledge_grant_unavailable"},
		{"pipeline.ai.http:", "processor_network_error"},
		{"pipeline.ai.status:", "processor_http_error"},
		{"pipeline.ai.decode:", "processor_response_decode_error"},
		{"pipeline.ai.new_request:", "processor_request_error"},
		{"pipeline.ai.marshal:", "request_serialization_error"},
	} {
		if strings.HasPrefix(text, item.prefix) {
			return item.reason
		}
	}
	return "unclassified_error"
}

const maxDurableAttempts = 6

func (s *durableService) quarantine(t *repository.DurableTurn, reason string) {
	c, done := cleanupCtx()
	defer done()
	ok, err := s.repo.QuarantineTurn(c, t, reason)
	if err != nil {
		slog.Error("pipeline.turn.quarantine_failed", "revision", t.Revision)
		return
	}
	if ok {
		batchRef := turnBatchRef(t)
		slog.Warn("sofia.quarantine", "event", "sofia.quarantine", "reason", reason, "batch_ref", batchRef)
	}
}

func (s *durableService) retry(t *repository.DurableTurn) {
	if t.Attempts >= maxDurableAttempts {
		s.quarantine(t, "attempt_limit")
		return
	}
	delay := time.Second * time.Duration(1<<min(t.Attempts, 6))
	if t.QueueRecovery && t.Phase == "dispatch" {
		delay *= 5
	}
	c, done := cleanupCtx()
	defer done()
	if err := s.repo.RetryTurn(c, t, delay); err != nil {
		slog.Error("pipeline.turn.retry_failed", "revision", t.Revision)
	}
}
func (s *durableService) Cancel(cid, vid int64) error {
	c, done := cleanupCtx()
	defer done()
	return s.repo.CancelTurn(c, cid, vid)
}
func (s *durableService) Shutdown(ctx context.Context) {
	s.cancel()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (s *durableService) failureNotice(ctx context.Context, t *repository.DurableTurn, e model.MessageEvent, batchID string, cause error) {
	if t.FailureNotified || ctx.Err() != nil {
		return
	}
	notice := defaultAIFailureNotice
	if v, ok := os.LookupEnv(aiFailureNoticeEnv); ok {
		notice = strings.TrimSpace(v)
	}
	if notice == "" {
		return
	}
	// Only explicit deferrals can request the CRM's guarded queue recovery.
	// Never announce a successful handoff before the CRM verifies ownership.
	if e.Metadata["agent_bot_name"] == "sofia_orquestradora_crcn" && e.Metadata["evoai_crm_event"] == "message_created" {
		notice = "Recebi sua mensagem. Nossa equipe atende por aqui todos os dias, das 9h às 20h, no horário de Brasília."
		if errors.Is(cause, aiIface.ErrProcessorDeferred) {
			ctx = aiModel.WithQueueRecovery(ctx, true)
		}
	}
	noticeContext := dispatchIface.WithDelivery(ctx, "notice:"+batchID, func(c context.Context) error {
		ok, err := s.repo.RenewTurn(c, t, turnLease)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("turn superseded")
		}
		return nil
	})
	ids := make([]string, 0, len(t.Events))
	for _, event := range t.Events {
		ids = append(ids, event.MessageID)
	}
	noticeContext = dispatchIface.WithSourceMessages(noticeContext, ids, e.AgentBotID)
	if err := s.dispatch.Dispatch(noticeContext, e.ContactID, e.ConversationID, notice, e.BotConfig, false, e.PostbackURL); err != nil {
		slog.Warn("pipeline.turn.final_notice_failed", "batch_ref", telemetryRef(batchID))
		return
	}
	c, done := cleanupCtx()
	defer done()
	_ = s.repo.MarkTurnNotified(c, t)
}

func turnBatchRef(t *repository.DurableTurn) string {
	if t == nil || len(t.Events) == 0 {
		return ""
	}
	ids := make([]string, 0, len(t.Events))
	for _, event := range t.Events {
		ids = append(ids, event.MessageID)
	}
	sort.Strings(ids)
	return telemetryRef(stableMessageID(ids))
}

func telemetryRef(id string) string {
	digest := sha256.Sum256([]byte(id))
	return hex.EncodeToString(digest[:12])
}
