# Reconciliação de turnos e coordenação de sessões

## Comportamento

O Runtime mantém os eventos e o resultado já salvo no Redis. Conflitos 409 do Processor, falhas de transporte de resultado desconhecido, respostas 500/502/504 e falhas de entrega são retirados da fila automática e registrados no índice `bot_runtime:durable:v2:quarantine`. Outras falhas transitórias têm teto de seis tentativas duráveis, além das tentativas HTTP configuradas. A resposta salva não deve ser gerada novamente para recuperar uma entrega.

O Processor preserva registros de idempotência em processamento após expirar a janela de retenção. Uma execução expirada exige revisão. O lock consultivo PostgreSQL coordena a execução ADK e a inclusão de eventos pelo CRM entre réplicas participantes. O CRM recebe 503 enquanto a sessão está ocupada e pode tentar novamente com o mesmo invocation_id.

## Operação

1. Identifique o turno pelo índice de quarentena e correlacione a conversa, o identificador da mensagem e os registros de idempotência do Processor. Restrinja o acesso ao Redis, pois o payload pode conter credenciais e dados pessoais. Evite copiar o payload para logs.
2. Verifique histórico ADK, efeitos das ferramentas e registro de entrega no CRM. Se o resultado já foi entregue, não reenvie. Se houve efeito externo, confira seu resultado na origem antes de qualquer ação.
3. Registre a decisão e preserve a evidência. Não apague chaves nem mova o turno de volta para a fila automaticamente. Não há endpoint de reconciliação ou reenvio manual neste candidato.
4. Verifique os alertas `pipeline.turn.reconciliation_required` e `pipeline.turn.quarantine_failed`. Falha ao persistir a quarentena exige investigação imediata do Redis e pode deixar o turno elegível após a expiração do lease.

## Homologação

Validar primeiro todas as réplicas do Processor com a proteção de sessão. Durante a troca de versão, drenar escritores antigos antes de admitir tráfego concorrente. O lock é cooperativo e depende da conexão PostgreSQL; manter as verificações de revisão do ADK. Dimensionar o pool de conexões por réplica e monitorar 503 e sincronizações CRM esgotadas.

Validar depois o Runtime com perda de resposta, falha parcial de entrega, recuperação após reinício e preservação do payload. Os registros antigos já em processamento ou em quarentena precisam de revisão própria. Nenhuma migração ou reexecução automática desses registros é feita por esta alteração.
