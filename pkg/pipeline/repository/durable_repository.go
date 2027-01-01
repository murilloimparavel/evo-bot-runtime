package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"github.com/redis/go-redis/v9"
)

// DurableTurn is the recoverable unit of work. Events remain here until delivery
// is acknowledged. Credentials are private Redis data, never logged.
type DurableTurn struct {
	Key              string               `json:"key"`
	Revision         int64                `json:"revision"`
	Token            string               `json:"token,omitempty"`
	Phase            string               `json:"phase"`
	Events           []model.MessageEvent `json:"events"`
	DueAt            int64                `json:"due_at"`
	Attempts         int                  `json:"attempts"`
	Content          string               `json:"content,omitempty"`
	Provenance       string               `json:"provenance,omitempty"`
	QuarantineReason string               `json:"quarantine_reason,omitempty"`
	LiveAfterMS      int64                `json:"live_after_ms,omitempty"`
	FinalNotice      bool                 `json:"final_notice,omitempty"`
	FailureNotified  bool                 `json:"failure_notified,omitempty"`
	QueueRecovery    bool                 `json:"queue_recovery,omitempty"`
	TerminalHandoff  bool                 `json:"terminal_handoff,omitempty"`
}

type DurableRepository interface {
	AcceptEvent(context.Context, *model.MessageEvent) error
	ReadyTurns(context.Context, int) ([]string, error)
	ClaimTurn(context.Context, string, string, time.Duration) (*DurableTurn, error)
	RenewTurn(context.Context, *DurableTurn, time.Duration) (bool, error)
	SaveTurnResult(context.Context, *DurableTurn, string, string, bool) (bool, error)
	MarkTurnNotified(context.Context, *DurableTurn) error
	RetryTurn(context.Context, *DurableTurn, time.Duration) error
	QuarantineTurn(context.Context, *DurableTurn, string) (bool, error)
	CompleteTurn(context.Context, *DurableTurn) (bool, error)
	ReleaseTurn(context.Context, *DurableTurn) error
	CancelTurn(context.Context, int64, int64) error
}

const readyTurnsKey = "bot_runtime:durable:v2:ready"
const quarantineTurnsKey = "bot_runtime:durable:v2:quarantine"

// ErrLegacyTurnPending prevents new work from bypassing an unreconciled v1 turn.
var ErrLegacyTurnPending = errors.New("legacy durable turn requires reconciliation")
var ErrTurnQuarantined = errors.New("durable turn requires quarantine review")
var ErrReviewPreconditionFailed = errors.New("turn review precondition failed")

// QuarantineReviewer is an intentionally separate administrative capability.
type QuarantineReviewer interface {
	ReviewQuarantinedTurn(context.Context, string, string, bool) (string, error)
}

var reviewableTurnKey = regexp.MustCompile(`^bot_runtime:durable:(v2:)?[0-9]+:[0-9]+(:cycle:[1-9][0-9]*)?$`)

// ReviewQuarantinedTurn previews (apply=false) or atomically archives a blocked
// v2 or legacy turn. expectedRaw is an exact compare-and-set precondition. The
// operation deliberately leaves receipt keys untouched so archived message IDs
// remain deduplicated after later events are accepted.
func (r *redisPipelineRepository) ReviewQuarantinedTurn(ctx context.Context, key, expectedRaw string, apply bool) (string, error) {
	if !reviewableTurnKey.MatchString(key) {
		return "", ErrReviewPreconditionFailed
	}
	digest := sha256.Sum256([]byte(key + "\x00" + expectedRaw))
	archive := "bot_runtime:durable:reviewed:" + hex.EncodeToString(digest[:])
	legacy := !strings.HasPrefix(key, "bot_runtime:durable:v2:")
	base, _, cycle := strings.Cut(key, ":cycle:")
	if legacy && cycle {
		return "", ErrReviewPreconditionFailed
	}
	v2Key := base
	if legacy {
		v2Key = strings.Replace(key, "bot_runtime:durable:", "bot_runtime:durable:v2:", 1)
	}
	ready := readyTurnsKey
	if legacy {
		ready = "bot_runtime:durable:ready"
	}
	keys := []string{key, key + ":lease", quarantineTurnsKey, archive, ready}
	var stored struct {
		Events []json.RawMessage `json:"events"`
	}
	if json.Unmarshal([]byte(expectedRaw), &stored) != nil || len(stored.Events) == 0 {
		return "", ErrReviewPreconditionFailed
	}
	for _, raw := range stored.Events {
		if raw[0] == '"' {
			var encoded string
			if json.Unmarshal(raw, &encoded) != nil {
				return "", ErrReviewPreconditionFailed
			}
			raw = []byte(encoded)
		}
		var e model.MessageEvent
		if json.Unmarshal(raw, &e) != nil || e.AgentBotID == "" || e.MessageID == "" || e.ContactID <= 0 || e.ConversationID <= 0 ||
			durableKey(e.ContactID, e.ConversationID) != v2Key {
			return "", ErrReviewPreconditionFailed
		}
		receipt := sha256.Sum256([]byte(e.AgentBotID + "\x00" + e.MessageID))
		keys = append(keys, base+":receipt:"+hex.EncodeToString(receipt[:]))
	}
	const check = `
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
if redis.call('EXISTS',KEYS[2],KEYS[4])~=0 then return 0 end
if ARGV[2]=='0' and not redis.call('ZSCORE',KEYS[3],KEYS[1]) then return 0 end
redis.call('ZSCORE',KEYS[5],KEYS[1])
for i=6,#KEYS do
  if redis.call('PTTL',KEYS[i])~=-1 then return 0 end
end
`
	const commit = `
redis.call('RENAME',KEYS[1],KEYS[4])
redis.call('PERSIST',KEYS[4])
if ARGV[2]=='0' then redis.call('ZREM',KEYS[3],KEYS[1]) end
redis.call('ZREM',KEYS[5],KEYS[1])
return 1`
	var result *redis.Cmd
	if apply {
		result = r.rdb.Eval(ctx, check+commit, keys, expectedRaw, legacy)
	} else {
		result = r.rdb.EvalRO(ctx, check+"return 1", keys, expectedRaw, legacy)
	}
	ok, err := result.Int()
	if err != nil {
		return "", err
	}
	if ok != 1 {
		return "", ErrReviewPreconditionFailed
	}
	return archive, nil
}

func durableKey(contactID, conversationID int64) string {
	return fmt.Sprintf("bot_runtime:durable:v2:%d:%d", contactID, conversationID)
}

// Only the authenticated CRM sets this clock on a live, eligible Sofia input.
// Neither the worker retry time nor the model's conversation history is evidence.
func liveInputMS(e *model.MessageEvent) int64 {
	b := e.Resolution
	if b == nil || b.ResolvedMS < 0 || b.ReceivedMS <= b.ResolvedMS || b.ReceivedMS > time.Now().UnixMilli() ||
		e.Metadata["agent_bot_name"] != "sofia_orquestradora_crcn" || e.Metadata["evoai_crm_event"] != "message_created" {
		return 0
	}
	return b.ReceivedMS
}

func (r *redisPipelineRepository) AcceptEvent(ctx context.Context, e *model.MessageEvent) error {
	raw, err := json.Marshal(e)
	if err != nil {
		return err
	}
	key := durableKey(e.ContactID, e.ConversationID)
	digest := sha256.Sum256([]byte(e.AgentBotID + "\x00" + e.MessageID))
	receipt := key + ":receipt:" + hex.EncodeToString(digest[:])
	legacyKey := fmt.Sprintf("bot_runtime:durable:%d:%d", e.ContactID, e.ConversationID)
	legacyReceipt := legacyKey + ":receipt:" + hex.EncodeToString(digest[:])
	// Receipt and payload are committed together; no acceptance marker can exist
	// without its corresponding recoverable event. No TTL on unfinished work.
	var resolved int64
	if b := e.Resolution; b != nil && b.ResolvedMS > 0 && b.ReceivedMS > b.ResolvedMS && b.ReceivedMS <= time.Now().UnixMilli() {
		resolved = b.ResolvedMS
	}
	result, err := r.rdb.Eval(ctx, `
 if redis.call('EXISTS',KEYS[4]) == 1 then return -1 end
 local current=redis.call('GET',KEYS[7])
 local live=redis.call('GET',KEYS[8])
 local key=KEYS[1]
 local epoch=ARGV[3]
 local received=tonumber(ARGV[4])
 if current then
   if live and live==current and tonumber(epoch)<=tonumber(current) then
     if received<=tonumber(current) then return -2 end
     epoch=current
   elseif tonumber(epoch)<tonumber(current) then return -2 end
   key=key..':cycle:'..current
 end
 local blocked=redis.call('ZSCORE',KEYS[5],key)
 local advance = blocked or (current and epoch ~= current)
 if advance then
   if redis.call('EXISTS',key..':lease') == 1 or redis.call('ZSCORE',KEYS[3],key) then return -2 end
   live=false
   if blocked then
     local frozen=redis.call('GET',key)
     if not frozen then return -2 end
     if tonumber(epoch)<=tonumber(blocked) then
       -- No resolution: require a strictly newer input and an intact
       -- quarantined turn. Leave its bytes, score and receipts untouched.
       if received<=tonumber(blocked) then return -2 end
       local ok,old=pcall(cjson.decode,frozen)
       if not ok or type(old)~='table' or old.key~=key or not old.quarantine_reason
           or type(old.events)~='table' or #old.events==0 then return -2 end
       epoch=blocked
       live=epoch
     end
   elseif redis.call('EXISTS',key) == 1 then return -2 end
   key=KEYS[1]..':cycle:'..epoch
   if redis.call('EXISTS',key,key..':lease') ~= 0 or redis.call('ZSCORE',KEYS[5],key) then return -2 end
 end
 if redis.call('EXISTS',KEYS[6]) == 1 then return -1 end
 if redis.call('EXISTS',KEYS[2]) == 1 then return 0 end
 local raw=redis.call('GET',key); local t
 if raw then t=cjson.decode(raw) else t={key=key,revision=0,events={}} end
 if live then t.live_after_ms=tonumber(live) end
 table.insert(t.events,ARGV[1]); t.revision=t.revision+1
 t.phase='waiting'; t.token=''; t.due_at=tonumber(ARGV[2]); t.attempts=0
 t.content=nil; t.provenance=nil; t.terminal_handoff=nil; t.queue_recovery=nil; t.failure_notified=nil; t.final_notice=nil
 local value=cjson.encode(t)
 if advance then
   redis.call('SET',KEYS[7],epoch)
   if live then redis.call('SET',KEYS[8],live) else redis.call('DEL',KEYS[8]) end
 end
 redis.call('SET',key,value)
 redis.call('SET',KEYS[2],'1')
 redis.call('ZADD',KEYS[3],ARGV[2],key); return 1
 `, []string{key, receipt, readyTurnsKey, legacyKey, quarantineTurnsKey, legacyReceipt, key + ":current", key + ":live"}, raw, time.Now().Add(time.Duration(e.BotConfig.DebounceTime)*time.Second).UnixMilli(), resolved, liveInputMS(e)).Int()
	if err != nil {
		return err
	}
	if result == -1 {
		return ErrLegacyTurnPending
	}
	if result == -2 {
		return ErrTurnQuarantined
	}
	return nil
}
func (r *redisPipelineRepository) ReadyTurns(ctx context.Context, limit int) ([]string, error) {
	return r.rdb.ZRangeByScore(ctx, readyTurnsKey, &redis.ZRangeBy{Min: "-inf", Max: fmt.Sprint(time.Now().UnixMilli()), Offset: 0, Count: int64(limit)}).Result()
}
func (r *redisPipelineRepository) ClaimTurn(ctx context.Context, key, token string, lease time.Duration) (*DurableTurn, error) {
	raw, err := r.rdb.Eval(ctx, `
 if redis.call('ZSCORE',KEYS[4],KEYS[1]) then return '' end
 local raw=redis.call('GET',KEYS[1]); if not raw then redis.call('ZREM',KEYS[2],KEYS[1]); return '' end
 if redis.call('EXISTS',KEYS[3]) == 1 then
   redis.call('ZADD',KEYS[2],tonumber(ARGV[1])+math.max(1,redis.call('PTTL',KEYS[3])),KEYS[1]); return ''
 end
 local ok,t=pcall(cjson.decode,raw)
 if not ok or type(t) ~= 'table' or type(t.due_at) ~= 'number' or type(t.attempts) ~= 'number' or type(t.revision) ~= 'number' or type(t.events) ~= 'table' then
   redis.call('ZREM',KEYS[2],KEYS[1]); redis.call('ZADD',KEYS[4],ARGV[1],KEYS[1]); return '__INVALID_TURN__'
 end
 if t.due_at>tonumber(ARGV[1]) then return '' end
 if not redis.call('SET',KEYS[3],ARGV[2],'NX','PX',ARGV[4]) then
 redis.call('ZADD',KEYS[2],tonumber(ARGV[1])+math.max(1,redis.call('PTTL',KEYS[3])),KEYS[1]); return '' end
 t.token=ARGV[2]; t.due_at=tonumber(ARGV[3]); t.attempts=t.attempts+1
 redis.call('SET',KEYS[1],cjson.encode(t)); redis.call('ZADD',KEYS[2],ARGV[3],KEYS[1]); return cjson.encode(t)
 `, []string{key, readyTurnsKey, key + ":lease", quarantineTurnsKey}, time.Now().UnixMilli(), token, time.Now().Add(lease).UnixMilli(), lease.Milliseconds()).Text()
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return nil, nil
	}
	if raw == "__INVALID_TURN__" {
		return nil, errors.New("invalid durable turn quarantined")
	}
	var t DurableTurn
	var stored struct {
		*DurableTurn
		Events []string `json:"events"`
	}
	stored.DurableTurn = &t
	if err = json.Unmarshal([]byte(raw), &stored); err == nil {
		for _, event := range stored.Events {
			var decoded model.MessageEvent
			decoder := json.NewDecoder(bytes.NewBufferString(event))
			decoder.UseNumber()
			if err = decoder.Decode(&decoded); err != nil {
				break
			}
			if err = decoded.Validate(); err != nil {
				break
			}
			base, epoch, cycle := strings.Cut(key, ":cycle:")
			validEpoch := !cycle || (decoded.Resolution != nil && fmt.Sprint(decoded.Resolution.ResolvedMS) == epoch)
			if t.LiveAfterMS != 0 {
				validEpoch = cycle && fmt.Sprint(t.LiveAfterMS) == epoch && liveInputMS(&decoded) > t.LiveAfterMS
			}
			if durableKey(decoded.ContactID, decoded.ConversationID) != base || !validEpoch {
				err = errors.New("event identity does not match turn")
				break
			}
			t.Events = append(t.Events, decoded)
		}
		if err == nil && (t.Key != key || len(t.Events) == 0) {
			err = errors.New("invalid durable turn")
		}
	}
	if err != nil {
		// Preserve the payload and receipts. Only the current lease owner may
		// remove this malformed turn from the ready queue.
		quarantined, quarantineErr := r.rdb.Eval(ctx, `
 if redis.call('GET',KEYS[2]) ~= ARGV[1] then return 0 end
 local raw=redis.call('GET',KEYS[1]); if not raw then redis.call('DEL',KEYS[2]); return 0 end
 local ok,current=pcall(cjson.decode,raw)
 if not ok or type(current) ~= 'table' or current.token ~= ARGV[1] then
   redis.call('DEL',KEYS[2]); return 0
 end
 redis.call('ZREM',KEYS[3],KEYS[1]); redis.call('DEL',KEYS[2])
 redis.call('ZADD',KEYS[4],ARGV[2],KEYS[1]); return 1
 `, []string{key, key + ":lease", readyTurnsKey, quarantineTurnsKey}, token, time.Now().UnixMilli()).Int()
		if quarantineErr != nil {
			return nil, fmt.Errorf("invalid durable turn; quarantine failed: %w", quarantineErr)
		}
		if quarantined == 0 {
			return nil, errors.New("invalid durable turn changed before quarantine")
		}
		return nil, errors.New("invalid durable turn quarantined")
	}
	return &t, nil
}

const guardTurn = `
 if redis.call('GET',KEYS[3])~=ARGV[2] then return 0 end
 local raw=redis.call('GET',KEYS[1]); if not raw then return 0 end
 local t=cjson.decode(raw)
 if t.revision~=tonumber(ARGV[1]) or t.token~=ARGV[2] then return 0 end
 `

func (r *redisPipelineRepository) RenewTurn(ctx context.Context, t *DurableTurn, lease time.Duration) (bool, error) {
	n, err := r.rdb.Eval(ctx, `
 if redis.call('GET',KEYS[3])~=ARGV[2] then return 0 end
 redis.call('PEXPIRE',KEYS[3],ARGV[4])
 `+guardTurn+`
 t.due_at=tonumber(ARGV[3]); redis.call('SET',KEYS[1],cjson.encode(t)); redis.call('ZADD',KEYS[2],ARGV[3],KEYS[1]); return 1
 `, []string{t.Key, readyTurnsKey, t.Key + ":lease"}, t.Revision, t.Token, time.Now().Add(lease).UnixMilli(), lease.Milliseconds()).Int()
	return n == 1, err
}
func (r *redisPipelineRepository) SaveTurnResult(ctx context.Context, t *DurableTurn, content, proof string, terminal bool) (bool, error) {
	n, err := r.rdb.Eval(ctx, guardTurn+`
 t.final_notice=(ARGV[7]=='true')
 if t.final_notice or ARGV[6]=='true' then t.attempts=1 end
 t.phase='dispatch'; t.content=ARGV[3]; t.provenance=ARGV[4]; t.terminal_handoff=(ARGV[5]=='true'); t.queue_recovery=(ARGV[6]=='true')
 redis.call('SET',KEYS[1],cjson.encode(t)); return 1
 `, []string{t.Key, readyTurnsKey, t.Key + ":lease"}, t.Revision, t.Token, content, proof, fmt.Sprint(terminal), fmt.Sprint(t.QueueRecovery && !terminal), fmt.Sprint(t.FinalNotice)).Int()
	return n == 1, err
}
func (r *redisPipelineRepository) RetryTurn(ctx context.Context, t *DurableTurn, delay time.Duration) error {
	_, err := r.rdb.Eval(ctx, guardTurn+`
 t.due_at=tonumber(ARGV[3]); t.token=''; redis.call('SET',KEYS[1],cjson.encode(t)); redis.call('ZADD',KEYS[2],ARGV[3],KEYS[1]); return 1
 `, []string{t.Key, readyTurnsKey, t.Key + ":lease"}, t.Revision, t.Token, time.Now().Add(delay).UnixMilli()).Result()
	return err
}

// QuarantineTurn preserves the payload and receipts while removing it from retries.
func (r *redisPipelineRepository) QuarantineTurn(ctx context.Context, t *DurableTurn, reason string) (bool, error) {
	n, err := r.rdb.Eval(ctx, guardTurn+`
 t.quarantine_reason=ARGV[3]; t.token=''
 redis.call('SET',KEYS[1],cjson.encode(t))
 redis.call('ZREM',KEYS[2],KEYS[1])
 redis.call('ZADD',KEYS[4],ARGV[4],KEYS[1])
 redis.call('DEL',KEYS[3]); return 1
 `, []string{t.Key, readyTurnsKey, t.Key + ":lease", quarantineTurnsKey}, t.Revision, t.Token, reason, time.Now().UnixMilli()).Int()
	return n == 1, err
}

func (r *redisPipelineRepository) CompleteTurn(ctx context.Context, t *DurableTurn) (bool, error) {
	n, err := r.rdb.Eval(ctx, guardTurn+`
 redis.call('DEL',KEYS[1]); redis.call('ZREM',KEYS[2],KEYS[1]); return 1
 `, []string{t.Key, readyTurnsKey, t.Key + ":lease"}, t.Revision, t.Token).Int()
	return n == 1, err
}
func (r *redisPipelineRepository) CancelTurn(ctx context.Context, cid, vid int64) error {
	_, err := r.rdb.Eval(ctx, `local key=KEYS[1]
 local epoch=redis.call('GET',key..':current')
 if epoch then key=key..':cycle:'..epoch end
 if redis.call('ZSCORE',KEYS[3],key) then return 0 end
 redis.call('DEL',key);redis.call('ZREM',KEYS[2],key);return 1`, []string{durableKey(cid, vid), readyTurnsKey, quarantineTurnsKey}).Result()
	return err
}

func (r *redisPipelineRepository) ReleaseTurn(ctx context.Context, t *DurableTurn) error {
	_, err := r.rdb.Eval(ctx, `if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
 redis.call('DEL',KEYS[1]); local raw=redis.call('GET',KEYS[2])
 if raw then local t=cjson.decode(raw);redis.call('ZADD',KEYS[3],t.due_at,KEYS[2]) end
 return 1`, []string{t.Key + ":lease", t.Key, readyTurnsKey}, t.Token).Result()
	return err
}

func (r *redisPipelineRepository) MarkTurnNotified(ctx context.Context, t *DurableTurn) error {
	_, err := r.rdb.Eval(ctx, guardTurn+`t.failure_notified=true;redis.call('SET',KEYS[1],cjson.encode(t));return 1`, []string{t.Key, readyTurnsKey, t.Key + ":lease"}, t.Revision, t.Token).Result()
	return err
}
