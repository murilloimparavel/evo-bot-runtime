package service

import (
	"regexp"
	"strings"
)

func normalizeReply(text string) string {
	return strings.Join(strings.Fields(stripFormatting.Replace(text)), " ")
}

var sofiaPrivate = regexp.MustCompile("(?i)" +
	"(?:n[aã]o (?:enviar|mandar|responder) (?:novas? )?(?:mensagens?|ao cliente|ao h[oó]spede)|" +
	"equipe humana (?:j[aá] )?(?:est[aá] (?:conduzindo|atendendo)|assumiu o atendimento)|" +
	"(?:nota|coment[aá]rio|orientaç[aã]o|registro) intern[oa]|atendimento humano est[aá] em (?:curso|andamento)|" +
	"sofia_orquestradora_crcn|subagent_[a-z_]+|function_response|</?(?:analysis|think|internal|system)>)")

var sofiaUnverified = regexp.MustCompile("(?i)" +
	"(?:(?:est[aá]|entrou|colocad[oa]) na fila(?:[.!?, ]|$)|" +
	"(?:encaminhei|transferi|vou (?:encaminhar|transferir)|foi (?:encaminhad[oa]|transferid[oa])|" +
	"n[aã]o (?:foi poss[ií]vel|consigo|consegui) (?:concluir o encaminhamento|transferir|encaminhar))" +
	"[^.!?]{0,90}(?:fila|equipe|atendente|atendimento humano))")

// SofiaPublicReply is a last resort for a blocked result, never another model
// invocation or a request to transfer the conversation.
func SofiaPublicReply(content, message string, terminal, recovering bool) (string, bool) {
	plain := normalizeReply(content)
	if !internalReply.MatchString(plain) && !sofiaPrivate.MatchString(plain) &&
		(terminal || !sofiaUnverified.MatchString(plain)) {
		return content, false
	}
	if terminal || recovering || sofiaUnverified.MatchString(plain) {
		return "Nossa equipe atende por aqui todos os dias, das 9h às 20h, no horário de Brasília.", true
	}
	if strings.Contains(strings.ToLower(message), "voucher") {
		return "Para verificar o voucher, pode confirmar o código da reserva? Não envie senha nem PIN.", true
	}
	return "Desculpe, preciso de mais um detalhe para continuar. Pode me explicar o que precisa?", true
}
