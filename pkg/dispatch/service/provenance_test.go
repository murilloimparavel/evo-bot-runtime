package service_test

import (
	"context"
	"encoding/json"
	aiModel "github.com/EvolutionAPI/evo-bot-runtime/pkg/ai/model"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/dispatch/service"
	"github.com/EvolutionAPI/evo-bot-runtime/pkg/pipeline/model"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDispatch_OnlyExactUntransformedTextCarriesProvenance(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     model.BotConfig
		content string
		wantErr bool
	}{
		{"exact", model.BotConfig{}, "Escolha a opção azul", false},
		{"whitespace", model.BotConfig{}, "  Escolha a opção azul\n", false},
		{"signature", model.BotConfig{MessageSignature: "Sofia: "}, "Escolha a opção azul", true},
		{"segmented", model.BotConfig{TextSegmentationEnabled: true, TextSegmentationLimit: 7}, "Escolha a opção azul", false},
		{"media", model.BotConfig{}, "Foto https://example.test/file.jpg", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var received []string
			var texts []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				proof, _ := body["knowledge_provenance"].(string)
				received = append(received, proof)
				text, _ := body["content"].(string)
				texts = append(texts, text)
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()
			ctx := aiModel.WithResponseProvenance(context.Background(), "opaque-signed-proof")
			err := service.NewDispatchEngine("secret").Dispatch(ctx, 1, 1, tc.content, tc.cfg, false, server.URL)
			if tc.wantErr {
				if err == nil || len(received) != 0 {
					t.Fatal("transformed response must not be sent")
				}
				return
			}
			if err != nil || len(received) != 1 || received[0] != "opaque-signed-proof" || texts[0] != tc.content {
				t.Fatalf("proof lost or response split: %v", err)
			}
		})
	}
}
