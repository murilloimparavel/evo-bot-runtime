// Command sofia-review archives a single reviewed turn. It never invokes the pipeline.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/repository"
	"github.com/redis/go-redis/v9"
)

type request struct {
	contact, conversation int64
	legacy                bool
	cycle                 int64
	approval              string
}

func (r request) key() (string, error) {
	if r.contact <= 0 || r.conversation <= 0 {
		return "", errors.New("positive contact and conversation required")
	}
	prefix := "bot_runtime:durable:v2:"
	if r.legacy {
		prefix = "bot_runtime:durable:"
	}
	if r.cycle < 0 || (r.legacy && r.cycle != 0) {
		return "", errors.New("invalid cycle")
	}
	key := fmt.Sprintf("%s%d:%d", prefix, r.contact, r.conversation)
	if r.cycle > 0 {
		key += fmt.Sprintf(":cycle:%d", r.cycle)
	}
	return key, nil
}

func review(ctx context.Context, client *redis.Client, req request) (string, error) {
	key, err := req.key()
	if err != nil {
		return "", err
	}
	raw, err := client.Get(ctx, key).Result()
	if err != nil || raw == "" {
		return "", errors.New("turn unavailable")
	}
	reviewer := repository.NewPipelineRepository(client, nil).(repository.QuarantineReviewer)
	ref, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, false)
	if err != nil {
		return "", errors.New("review preconditions not met")
	}
	if req.approval == "" {
		return "preview " + ref, nil
	}
	if ref != req.approval {
		return "", errors.New("preview changed or invalid")
	}
	archived, err := reviewer.ReviewQuarantinedTurn(ctx, key, raw, true)
	if err != nil {
		return "", errors.New("archive not confirmed; inspect state before proceeding")
	}
	return "archived " + archived, nil
}

func run() error {
	var req request
	flag.Int64Var(&req.contact, "contact", 0, "runtime contact reference")
	flag.Int64Var(&req.conversation, "conversation", 0, "conversation display number")
	flag.Int64Var(&req.cycle, "cycle", 0, "CRM resolution timestamp in milliseconds for an isolated cycle")
	flag.BoolVar(&req.legacy, "legacy", false, "review legacy record instead of v2")
	flag.StringVar(&req.approval, "archive-reviewed", "", "exact reference from reviewed preview (default is read only)")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	opts, err := redis.ParseURL(os.Getenv("REDIS_URL"))
	if err != nil {
		return errors.New("explicit REDIS_URL required")
	}
	client := redis.NewClient(opts)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := review(ctx, client, req)
	if err == nil {
		fmt.Println(result)
	}
	return err
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
