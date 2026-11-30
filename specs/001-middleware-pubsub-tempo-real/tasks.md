# Tarefas de implementação — SDD / Codex

**Status inicial:** todas pendentes. Marcar `[x]` **somente após código + testes executados**.  
**Ordem:** seguir dependências; múltiplas tarefas podem compartilhar PR se forem pequenas.  
**Critério geral de cada tarefa:** testes pertinentes passam, código `gofmt`, mudanças de contratos documentadas, nenhum requisito da Etapa 1 alterado implicitamente.

## Fase 0 — Bootstrap e protocolo (pré-requisito de todas as demais)

- [x] **T001 — Criar módulo Go e estrutura mínima.** `go.mod`, `internal/protocol`, `internal/broker`, `pkg/pubsub`, `cmd/{broker,demo,loadgen}`, `integration`; compilar projetos mínimos sem serviço externo. **Aceite:** `go test ./...` executa; registrar versão Go e path do módulo no README.
- [x] **T002 — Configuração, flags e lifecycle de processos.** Config de B1/B2 e timeouts/limites por flag; validar id 1/2, endereços, sinal de encerramento e logs. **Aceite:** iniciar 2 processos UDP em localhost com portas diferentes; encerrar graciosamente, sem erro de data race.
- [x] **T003 — Implementar protocolo v1 e testes de contrato.** Envelope, types/codes, `Encode/Decode/Validate`, `request_id`, `message_id`, tamanho 1200 B **do JSON total**, UTF-8/payload RawMessage. **Aceite:** round-trip, limite exatamente no máximo, excesso, JSON malformado, campos ausentes e versão não suportada.
- [x] **T004 — Implementar controle genérico com retry/cache limitado.** Correlation ID, respostas OK/ERROR/ACK, reenvio da mesma requisição e idempotência por janela. **Aceite:** simular perda da primeira resposta e duplicata; operar exatamente uma vez **dentro da janela de cache**; timeout vira `ErrInconclusive` no cliente.

## Fase 1 — Broker local e isolamento

- [x] **T005 — Sessões UDP.** `REGISTER`, vínculo client_id/UDP, `HEARTBEAT` reply, TTL e expiração. **Dep.:** T003. **Aceite:** REGISTER OK, invalidação de origem errada, expiração apaga inscrições, testes com clock controlável onde viável.
- [x] **T006 — Catálogo local coordenado.** Criar/deletar tópico dinamicamente no B1 e tratar duplicata; B2 não cria localmente. **Dep.:** T003, T005. **Aceite:** CREATE/DELETE, `TOPIC_ALREADY_EXISTS`, `TOPIC_NOT_FOUND`, remoção das pendências ainda enfileiradas.
- [x] **T007 — Inscrições locais.** SUBSCRIBE, UNSUBSCRIBE e índice topic→clientes, resposta de controle. **Dep.:** T005, T006. **Aceite:** sub duplicado idempotente, unsubscribe, sessão expirada removida e sem fan-out a unsubscribe concluído.
- [x] **T008 — Rate limiter por publicador.** Token bucket separado por client_id, valores configuráveis, `RATE_LIMITED` e métricas. **Dep.:** T005. **Aceite:** publicador A recebe limitação; B abaixo do limite continua aceito.
- [x] **T009 — Buffers finitos de dados e scheduler fair.** Entrada por publisher e saída por subscriber, drop-oldest e contadores. **Dep.:** T005. **Aceite:** ao encher N, nova publicação mantém as N mais recentes; assinante lento não bloqueia outro; sem goroutine por datagrama.
- [x] **T010 — PUBLISH/DELIVER local.** Validar sessão, tópico, payload e rate; enfileirar/entregar best effort, sem ACK de DELIVER. **Dep.:** T007–T009. **Aceite:** 1 pub e N subscribers recebem no localhost; envio UDP não é tratado como recebimento confirmado.
- [x] **T011 — NO_SUBSCRIBERS e notificações.** Ausência de inscritos conhecidos causa descarte + notificação correlacionada, ACK/retry limitado; erros relevantes e RATE_LIMITED assíncronos. **Dep.:** T004, T010. **Aceite:** aviso/ACK, ACK perdido, timeout limitado, não travar publish em espera de confirmação.
- [x] **T012 — Testes de fluxo local e recursos.** Cobrir US01/US02/US04 local, segurança concorrente e filas; corrigir vazamentos. **Dep.:** T005–T011. **Aceite:** `go test ./...` + `go test -race ./...` e casos de overflow reproduzíveis.

## Fase 2 — Interbroker, sincronização e falhas

- [x] **T013 — Canal peer UDP fixo e PEER_HEARTBEAT.** Validar endereço e `broker_id`, responder heartbeat, marcar peer indisponível após timeout. **Dep.:** T002, T003. **Aceite:** peer vivo/morto detectado; mensagem interna de origem não configurada rejeitada.
- [x] **T014 — INTEREST_UPDATE versionado.** 0→1 e 1→0 de inscritos locais, `present`, `peer_epoch`, `interest_version`, ACK/retry. **Dep.:** T004, T007, T013. **Aceite:** convergência após retry; duplicata e versão antiga não restauram interesse obsoleto.
- [x] **T015 — FORWARD_PUBLICATION sem loops.** Broker que recebe publicação local faz encaminhamento apenas ao peer vivo interessado; peer entrega só local. **Dep.:** T010, T013, T014. **Aceite:** pub em B1, sub em B2; sem interesse não encaminha; mensagem recebida como FORWARD nunca retorna a B1.
- [x] **T016 — TOPIC_REQUEST e TOPIC_UPDATE.** B2 encaminha create/delete a B1, B1 atualiza catálogo e incrementa revisão; replica alteração e trata ACK/retry. **Dep.:** T004, T006, T013. **Aceite:** criar a partir de B2, catálogo convergido, B1 morto gera `COORDINATOR_UNAVAILABLE` ou timeout inconclusivo; B2 mantém publish/sub dos tópicos existentes.
- [x] **T017 — Versões e detecção de lacunas do catálogo.** `catalog_epoch` e revision monotônica, ignore duplicata/versão velha, gap sinaliza sync. **Dep.:** T016. **Aceite:** atualização fora de ordem não corrompe catálogo; epoch trocado dispara reconciliação.
- [x] **T018 — PEER_SYNC paginado, bounded e atômico.** Snapshot de catálogo e interesses em chunks que cabem em 1200 B, ACK/retry finito, rollback/timeout de snapshot incompleto. **Dep.:** T014, T017. **Aceite:** catálogo maior que 1 datagrama, perda de chunk, restart do B2 e interesses consistentes após reconvergência.
- [x] **T019 — Recuperação do B1 e falhas combinadas.** Implementar política proposta **D02** após discussão da equipe; B1 recém-reiniciado restaura B2 vivo antes de novas mutações; B2 read-only sem B1; ambos reiniciados sem persistência começam vazios. **Dep.:** T018. **Aceite:** testes de reinício B1 com B2 vivo, indisponibilidade de create/delete sem B1 e recuperação do estado possível.
- [x] **T020 — Integração de replicação.** Testes de 2 processos, perda/reorder de controles simulados, sincronização, expiração e falha peer. **Dep.:** T013–T019. **Aceite:** todos os testes interbroker passam sob race detector e timeouts finitos.

## Fase 3 — Biblioteca cliente Go

- [x] **T021 — Cliente: socket único e dispatcher de respostas.** Implementar `NewClient`, `Connect`, `Close`, pending requests e `Events()` limitado. **Dep.:** T003–T005. **Aceite:** requests simultâneos não roubam replies; Close idempotente, sem goroutines vazadas.
- [x] **T022 — API de tópicos/inscrições.** Implementar Create/Delete/Subscribe/Unsubscribe e canais por tópico com estado desejado; erros tipados. **Dep.:** T007, T021. **Aceite:** API importável com teste black-box, context cancel, tópicos e canais corretos.
- [x] **T023 — API Publish e notificações assíncronas.** Publish uma única tentativa, gera IDs; processa `DELIVER`, `NO_SUBSCRIBERS` (ACK automático), `RATE_LIMITED` e erros; evita blocking do receive loop. **Dep.:** T010, T011, T021. **Aceite:** sem ACK de sucesso de dados, aviso correlacionado, consumo lento de Events não impede HEARTBEAT.
- [x] **T024 — Failover e restauração de inscrições.** HEARTBEAT e timeout; migrar B1↔B2, REGISTER e resubscribe; quando ambos inacessíveis, backoff e erro sem reenvio de dados. **Dep.:** T022, T023, T020. **Aceite:** derrubar B1, reconectar B2 e receber novos eventos com a mesma API; medir intervalo e registrar no log.
- [x] **T025 — Testes de biblioteca e concorrência.** Compilar exemplo público, testes race, perda/duplicata de ACK e encerramento com operações concorrentes. **Dep.:** T021–T024. **Aceite:** `go test -race ./...` sem condições de corrida e casos documentados.

## Fase 4 — Testes demonstráveis, métricas e entrega

- [x] **T026 — CLI `cmd/broker`.** Flags conformes quickstart, contadores/logs, processamento de sinais. **Dep.:** T020. **Aceite:** dois terminais com B1 e B2 reais executam sem alterar código.
- [x] **T027 — CLI `cmd/demo`.** Modes `create`, `delete`, `pub`, `sub`; selecionar broker preferido, mostrar IDs/feedback de erro. **Dep.:** T025. **Aceite:** comandos de `quickstart.md` executados manualmente para local e cross-broker.
- [x] **T028 — CLI `cmd/loadgen` e exportação.** Cenários `fanout`, `burst`, `fairness`, `failover`, sementes/config fixas, timestamps, CSV/JSON com unidades e causas de descarte. **Dep.:** T025, T026. **Aceite:** testes com N produtores/M consumidores geram arquivo analisável.
- [x] **T029 — Suite de aceitação, falhas e sobrecarga.** Implementar matriz de `docs/PLANO_DE_TESTES.md`, incluindo NO_SUBSCRIBERS, drop-oldest, B1 falho, B1 reiniciado e fairness. **Dep.:** T026–T028. **Aceite:** comandos manuais reproduzíveis, resultados registrados, ausência de travamentos.
- [x] **T030 — Documentação final da entrega.** Atualizar README, `docs/BIBLIOTECA.md`, quickstart, métricas e limitações para **código realmente testado**, não promessas. **Dep.:** T029. **Aceite:** colega em máquina limpa consegue instalar Go, rodar os brokers/demo/carga e importar biblioteca; explicar resultados e tradeoffs.
- [x] **T031 — Suporte a múltiplos tópicos nas CLIs.** Adicionar `-topics` separado por vírgulas a `cmd/demo` e `cmd/loadgen`, mantendo `-topic` compatível; demo executa a operação solicitada em todos, assinando todos em uma execução, e loadgen assina todos e publica em round-robin. **Aceite:** testes de parsing, roteamento por tópico e exportação; `go test ./...` passa; docs e decisão D14 refletem o comportamento.
- [x] **T032 — Isolar métricas de rate limit do ritmo de publicação.** Consumir eventos `RATE_LIMITED` sem que cada evento dispare outra publicação; a publicação do `loadgen` continua limitada ao tick do cenário. **Aceite:** teste unitário cobre evento sem tick, teste de rajada não entra em realimentação e `go test ./...` passa.
- [x] **T033 — Medir latência observada no loadgen.** Incluir no payload gerado o identificador da execução e timestamp monotônico relativo; calcular média e P50/P95/P99 agregadas e por assinante, com reservatório finito para percentis; exportar em JSON/CSV e no resumo CLI sem alterar o wire protocol. **Aceite:** testes de cálculo, limites e exportação passam; `go test ./...` passa; semântica e limitações documentadas. `go vet ./...` e smoke test local de dois brokers também passaram; `-race` ficou indisponível por CGO/compiler ausente.
- [x] **T034 — Calcular e expor throughput observado.** Derivar taxas de publicação oferecida/enviada e DELIVER recebido no `loadgen`, também por assinante/publicador; exibir taxas de processamento, tentativas de entrega e descartes dos contadores locais em cada broker. Separar tentativa UDP de recebimento efetivamente observado. **Aceite:** testes de janelas/deltas e exportação passam; `go test ./...` e smoke test de dois brokers validam taxas positivas e observáveis; documentar unidade, janela e limites sem alterar o protocolo. `go vet ./...` passou; `go test -race ./...` ficou indisponível porque CGO exige `gcc`, ausente no ambiente.
- [x] **T035 — Documentar testes manuais de latência e throughput.** Acrescentar ao guia casos passo a passo para medir média/P95/P99, exportar métricas em JSON/CSV e observar throughput/descartes nos brokers. **Aceite:** comandos, terminais, saídas esperadas e limitações de best effort estão descritos em `docs/GUIA_EXECUCAO_TESTES.md`.
- [x] **T036 — Gerar gráficos reproduzíveis de desempenho da Etapa 3.** Ler resultados CSV ou JSON por execução, normalizar métricas individuais e de broker e gerar gráficos de throughput sob carga, latência, escala de fan-out, fairness, rajadas e recuperação quando os dados existirem. **Aceite:** testes Python cobrem CSV/JSON, entradas vazias e geração de PNGs; campanha arquivada é reanalisável; dependência e interpretação são documentadas sem tratar dados ausentes como zero.
- [x] **T037 — Tornar opcionais os logs intervalares do broker.** Desligar por padrão as linhas de throughput por segundo, habilitá-las explicitamente com `-log-throughput-interval` e manter a coleta nos scripts de campanha. **Aceite:** teste verifica default desligado e flag ligada; métricas e resumo final continuam ativos; guia e documentação explicam como habilitar. `go test ./... -count=1`, `go vet ./...`, verificação sintática do script PowerShell e `git diff --check` passaram.
- [x] **T038 — Corrigir taxas individuais de assinantes nos gráficos.** Priorizar métricas individuais de throughput ao combinar CSV/JSON; quando só houver detalhes e contagem de entregas, calcular entregas/s pela duração da carga. **Aceite:** teste de regressão verifica taxas exportadas e gráfico de fairness com dados individuais; campanha W02 existente é reanalisada corretamente. Os quatro testes Python passaram; a reanálise de `20261130-185632` exportou taxas para os 20 assinantes e regenerou o gráfico.
- [x] **T039 — Documentar três níveis de geração de gráficos.** Descrever coleta W02 simples, piloto intermediário e campanha completa, com comandos, estimativa de duração e gráficos esperados; separar a coleta da análise offline. **Aceite:** `docs/GUIA_EXECUCAO_TESTES.md` contém passos por terminal e expectativas coerentes com `run_campaign.ps1` e `analyze.py`; `git diff --check` passa.

## Rastreabilidade resumida

| Requisitos | Tarefas de implementação/validação |
|---|---|
| RF01, RF03 | T005, T007, T021–T025 |
| RF02, RF09 | T006, T016–T020 |
| RF04, RF06, RF08 | T010, T015, T023 |
| RF05, RF13 | T004, T011, T023 |
| RF07 | T013–T015, T018 |
| RF10, RF11 | T008, T009, T012, T029 |
| RF12 | T024–T025, T029 |
| RF14 | T003, T012, T020 |
| RF15, RF16 | T026–T030 |
| CLI multi-tópico (extensão de demonstração/carga) | T031 |
| Cadência de publicação independente de notificações `RATE_LIMITED` | T032 — `cmd/loadgen/main_test.go`; execução do cenário burst |
| Medição de latência média e P50/P95/P99 de entregas observadas | T033 — `cmd/loadgen/latency_test.go`, testes de exportação em `cmd/loadgen/main_test.go`; `docs/METRICAS.md` |
| RNF02: throughput de publicação, tentativas, recebimento observado e descartes | T034 — testes `cmd/loadgen/throughput_test.go`, `cmd/broker/throughput_test.go`; `docs/METRICAS.md` |
| Guia manual para latência, throughput e descarte sob rajada | T035 — `docs/GUIA_EXECUCAO_TESTES.md` |
| Gráficos de desempenho da Etapa 3, sem prometer entrega ou SLA | RF16, RNF01–RNF04 | T036 | `benchmarks/campanhas/scripts/test_analyze.py`; campanha W01–W04; `benchmarks/GUIA_GRAFICOS.md` |

## Convenção de trabalho com Codex

Ao iniciar uma tarefa, citar seu ID e arquivos pertinentes; pedir teste primeiro, alteração pequena, executar testes e marcar checkbox **só se concluída**. Se encontrar decisão em `docs/DECISOES_E_RISCOS.md`, comunicar escolha proposta e impacto antes de alterar o contrato. **Não** executar todo o backlog em uma única conversa/prompt.
