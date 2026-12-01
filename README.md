# Middleware Pub/Sub para Interação ao Vivo — SDD (Etapa 2)

> **Estado da implementação:** T001–T039 concluídas: brokers UDP, biblioteca, demonstração, gerador de carga e análise reproduzível de gráficos da Etapa 3.

> **Validação atual:** `go test ./...` e `go vet ./...` aprovados. No Windows, use Go 1.26.2 ou mais recente: Go 1.26.0/1.26.1 têm uma falha upstream no recebimento UDP que pode causar crash sob carga (`golang/go#78041`). `go test -race ./...` depende de compilador C disponível ao CGO.
> **Origem:** documento aprovado da Etapa 1 (10 páginas) e enunciado do projeto (5 páginas).
> **Objetivo:** código Go no repositório, biblioteca pública utilizável, duas instâncias UDP, CLI de demonstração e testes/medições reproduzíveis.

## O que este pacote contém

| Arquivo | Uso |
|---|---|
| `AGENTS.md` | Instruções persistentes para o Codex na raiz do repositório |
| `.specify/memory/constitution.md` | Princípios de projeto e critérios inegociáveis |
| `specs/001-middleware-pubsub-tempo-real/spec.md` | Requisitos, cenários e aceitação (O QUÊ) |
| `specs/001-middleware-pubsub-tempo-real/plan.md` | Desenho técnico e organização em Go (COMO) |
| `specs/001-middleware-pubsub-tempo-real/tasks.md` | Backlog em ordem implementável, com critérios de conclusão |
| `specs/001-middleware-pubsub-tempo-real/research.md` | Justificativas, escolhas técnicas e parâmetros propostos |
| `specs/001-middleware-pubsub-tempo-real/data-model.md` | Modelo de estado em memória e invariantes |
| `specs/001-middleware-pubsub-tempo-real/contracts/wire-protocol.md` | Contrato JSON/UDP, tipos, ACK, erros, replicação |
| `specs/001-middleware-pubsub-tempo-real/contracts/client-api.md` | Contrato da biblioteca Go para os consumidores do middleware |
| `specs/001-middleware-pubsub-tempo-real/quickstart.md` | Roteiro de execução local e testes manuais |
| `specs/001-middleware-pubsub-tempo-real/checklists/requirements.md` | Verificação de completude de especificação e entrega |
| `docs/DECISOES_E_RISCOS.md` | Lacunas técnicas da Etapa 1 e propostas explícitas, sem mudança silenciosa |
| `docs/PLANO_DE_TESTES.md` | Casos de teste funcionais e de falha/sobrecarga |
| `docs/GUIA_EXECUCAO_TESTES.md` | Roteiro manual PowerShell, comandos, evidências e resultados esperados |
| `docs/METRICAS.md` | Instrumentação e análise dos resultados, já visando a Etapa 3 |
| `docs/RELATORIO_FINAL.md` | Solução final, cenários, tradeoffs, resultados avaliados e defesa para apresentação |
| `benchmarks/GUIA_CAMPANHA.md` | Execução reproduzível dos cenários de desempenho W01–W04 |
| `benchmarks/GUIA_GRAFICOS.md` | Indicadores, interpretação e geração dos gráficos da campanha |
| `benchmarks/campanhas/scripts/analyze.py` | Normalização de CSV/JSON e geração offline de gráficos |
| `docs/BIBLIOTECA.md` | Guia público da biblioteca Go implementada |
| `docs/GUIA_CODEX.md` | Como conduzir o Codex por pequenas entregas orientadas às specs |
| `docs/RASTREABILIDADE.md` | Requisitos do documento de origem → spec → teste |

## Como começar

1. Descompacte **o conteúdo desta pasta na raiz do repositório Go** (não crie uma pasta `sdd-pubsub-go` dentro do projeto se quiser que o Codex leia `AGENTS.md` automaticamente).
2. Leia `docs/DECISOES_E_RISCOS.md`, sobretudo **D01–D04**. São propostas transparentes de detalhamento, não fatos previamente aprovados pelo professor.
3. Para validar a entrega, siga `docs/GUIA_EXECUCAO_TESTES.md` e registre o ambiente e os resultados dos cenários manuais.
4. Consulte `specs/001-middleware-pubsub-tempo-real/checklists/requirements.md` para as pendências de validação ainda abertas.

**Não é necessário instalar GitHub Spec Kit:** esta estrutura é **inspirada** nas convenções do Spec Kit, mas pode ser lida diretamente pelo Codex com `AGENTS.md`. Se a equipe decidir instalar a CLI oficial do Spec Kit, inicialize a integração separadamente e **não sobrescreva** estas especificações aprovadas.

## Base implementada (T001–T036)

- Módulo: `github.com/felipecartaxo/pd-go-projeto_final`; versão declarada: Go 1.26.
- `internal/protocol` codifica, decodifica e valida envelopes JSON v1 em um único datagrama de no máximo **1200 bytes**. `PUBLISH` e `DELIVER` são dados best effort; esta base não adiciona ACK ou retry para eles.
- `cmd/broker` processa `REGISTER`, `HEARTBEAT`, catálogo e inscrições locais, além de `PUBLISH`/`DELIVER` local. `PUBLISH` não recebe ACK positivo; `DELIVER` é uma tentativa UDP única, sem ACK/retry.
- Cada publicador tem token bucket configurável; cada publicador e assinante tem fila limitada com drop-oldest. O dispatcher round-robin e as filas individuais evitam que uma rajada ou assinante lento bloqueie os demais.
- Sem assinantes locais conhecidos, o broker envia `NO_SUBSCRIBERS` correlacionado e o repete no limite configurado até `ACK`; `RATE_LIMITED` é uma notificação de tentativa única. `Server.Metrics()` expõe contadores de aceitação, descarte e tentativas.
- Os dois brokers trocam `PEER_HEARTBEAT`, interesses versionados, atualizações de catálogo e snapshots `PEER_SYNC` limitados. Publicação só é encaminhada ao peer vivo com interesse conhecido e nunca retorna ao broker de origem.
- B1 permanece o único coordenador. B2 encaminha create/delete quando B1 está vivo; se não estiver, responde `COORDINATOR_UNAVAILABLE` e continua atendendo publish/subscribe para tópicos conhecidos. `OK` de mutação em B1 é commit local, não confirmação imediata da réplica.
- A biblioteca mantém um socket/leitor UDP ativo, correlação de controle e failover com re-registro/reinscrição. Publicações emitidas antes/durante a troca não são repetidas.
- `cmd/demo` executa create/delete/pub/sub/unsubscribe; ambas as CLIs aceitam `-topics topico-a,topico-b` ou, para compatibilidade, `-topic topico`. No demo, cada operação é aplicada a cada tópico e o modo `sub` acompanha todos simultaneamente. `cmd/loadgen` assina todos os tópicos, distribui publicações em round-robin e conta `RATE_LIMITED` sem usá-lo para acelerar novas publicações; grava CSV/JSON com throughput de publicação e entregas observadas, inclusive por assinante/publicador, além de latência média e P50/P95/P99. Os brokers mantêm contadores de taxas de processamento, tentativas e descartes; o log por intervalo é opt-in com `-log-throughput-interval` e fica desligado por padrão. `sent` e tentativas do broker não provam recebimento; veja `docs/METRICAS.md`. Em failover, interrompa/reinicie B1 externamente; o resultado não afirma perda zero.
- A CLI `cmd/demo` mostra confirmações `CREATE_TOPIC OK`, `DELETE_TOPIC OK` e `UNSUBSCRIBE OK`, além de `PUBLISH sent message_id=... topic=...`. Publicações podem receber `NO_SUBSCRIBERS` ou `RATE_LIMITED` durante uma breve janela assíncrona; ausências não são confirmação de entrega.

Para iniciar os dois listeners locais nesta etapa:

```bash
go run ./cmd/broker -id 1
go run ./cmd/broker -id 2
```

Execute os testes com `go test ./...`. Para a validação completa em Windows/PowerShell, incluindo dois brokers, demo, carga e failover, siga os comandos manuais em `docs/GUIA_EXECUCAO_TESTES.md`.

O detector de corridas exige CGO com compilador C configurado. A ausência desse
compilador no ambiente local não equivale a um resultado aprovado; consulte o
checklist de requisitos antes de declarar a entrega concluída.

Para gerar os gráficos de desempenho a partir de uma campanha existente,
instale a dependência de análise e siga `benchmarks/GUIA_GRAFICOS.md`. O
analisador aceita os resultados `result.csv` ou `result.json` e grava os PNGs
no diretório `charts` da campanha, sem alterar a execução do middleware.

## Limites assumidos

- Projeto **acadêmico**, não um serviço pronto para produção.
- Apenas **dois brokers fixos**, sem eleição de líder ou armazenamento permanente.
- O objeto do projeto é o **middleware**; terminal/CLI serve somente de exemplo e ensaio.
- `UDP + best effort` admite perda de publicações em sobrecarga, falhas e troca de broker.
- `OK` de controle não implica entrega de dados a assinantes.

## Fontes e precedência

1. Descrição da Etapa 1, especialmente seções 2.1, 2.3, 3.2, 3.3 e 4.
2. Enunciado, sobretudo requisitos mínimos e descrição das Etapas 2 e 3.
3. Esta especificação, que **detalha** escolhas deixadas abertas e sinaliza conflitos em `docs/DECISOES_E_RISCOS.md`.

Se houver conflito real com a Etapa 1, **sinalizar e pedir decisão**, em vez de trocar UDP por TCP, adicionar banco, criar um terceiro broker ou implementar entrega garantida.
