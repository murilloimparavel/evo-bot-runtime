package service

import (
	"strings"
	"testing"
)

func TestSofiaPreflight(t *testing.T) {
	for _, text := range []string{"A equipe humana está conduzindo o atendimento.", "Não enviar novas mensagens ao hóspede.", "Seu atendimento já está na fila.", "Já encaminhei seu atendimento para nossa equipe.", "Não foi possível transferir sua conversa para a equipe.", "**Nota interna**: recupere a sessão", "Não vou intervir"} {
		if safe, blocked := SofiaPublicReply(text, "oi", false, false); !blocked || safe == text || strings.Contains(safe, "fila") {
			t.Error(text)
		}
	}
	for _, text := range []string{"A entrada no parque está sujeita à fila da bilheteria.", "Tudo certo!", "https://portal.centraldereservascaldas.com/v/QA123"} {
		if _, blocked := SofiaPublicReply(text, "oi", false, false); blocked {
			t.Error(text)
		}
	}
	receipt := "Sua conversa entrou na fila de atendimento humano."
	if got, blocked := SofiaPublicReply(receipt, "oi", true, false); blocked || got != receipt {
		t.Fatal(got)
	}
	if _, blocked := SofiaPublicReply(receipt, "oi", false, true); !blocked {
		t.Fatal("recovery is not a receipt")
	}
}
