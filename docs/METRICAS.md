# Métricas e avaliação (instrumentadas na Etapa 2, analisar na Etapa 3)

## O que medir

`broker.Server.Metrics()` retorna contadores de processamento/tentativa. `cmd/loadgen` exporta observações locais em CSV/JSON (identificação do cenário, tópicos, contagens de publicação/entrega, métricas de latência e ambiente). `sent` só significa tentativa UDP local e `received` é entrega observada pelo assinante, nunca prova de entrega completa. Cada execução recebe um `run_id` automático quando não informado por `-run-id`.

| Métrica | Definição | Unidade / origem |
|---|---|---|
| `publish_offered_total` | Chamadas de `Publish` iniciadas pela carga | mensagens/cliente |
| `publish_sent_total` | Datagramas PUBLISH enviados localmente pela biblioteca | mensagens/cliente; **não** entrega |
| `publish_accepted_total` | PUBLISH aceitos pelo broker após validação/rate limit | mensagens/broker |
| `rate_limited_total` | PUBLISH rejeitados por limite individual | mensagens/broker e publicador |
| `no_subscribers_total` | PUBLISH descartados sem assinantes conhecidos | mensagens/broker |
| `queue_drop_oldest_total` | mensagens transitórias antigas expulsas por fila | mensagens/broker, tipo de fila |
| `deliver_attempted_total` | tentativas de envio DELIVER para clientes | datagramas/broker |
| `deliver_received_total` | DELIVER efetivamente observado no cliente | datagramas/assinante |
| `forward_attempted_total` | FORWARD_PUBLICATION tentados | datagramas/broker |
| `latency_mean_ms`, `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms` | tempo do timestamp de publicação inserido pelo gerador até a observação do `DELIVER` no assinante, no mesmo processo | milissegundos |
| `latency_samples` | entregas observadas com payload válido e `run_id` desta execução | amostras |
| `latency_percentile_samples` | amostras usadas para calcular P50/P95/P99; no máximo 1.000.000 no agregado global | amostras |
| `latency_unmeasured` | entregas observadas cujo payload não pôde ser associado a esta execução | mensagens |
| `subscriber_metrics` | contagem observada e estatísticas de latência para cada `loadgen-sub-N` | por assinante |
| `recovery_ms` | intervalo entre falha induzida/último evento e primeiro DELIVER após re-inscrição | milissegundos |
| `client_broker_switch_total` | trocas de broker feitas pela biblioteca | trocas/cliente |
| `peer_sync_duration_ms` | duração da sincronização completa de catálogo/interesses | milissegundos |
| `active_sessions`, `active_topics` | gauges de sessões e tópicos conhecidos | quantidade |

## Cálculos recomendados

- **Taxa de recebimento observada** = mensagens distintas recebidas pelo assinante / mensagens publicadas **aplicáveis** no intervalo. Com assinaturas alteradas, não usar denominador global sem ajustar período.
- **Taxa de perda observada** = 1 − taxa de recebimento (com caveat de duplicates e início/fim de teste).
- **Throughput recebido** = mensagens efetivamente recebidas / duração em segundos.
- **Deterioração de p95 sob agressor** = p95(B com A) / p95(B baseline), se baseline > 0; reportar valores absolutos também.
- **Fairness complementar:** throughput de B e drop counters quando A publica bursts; não simplificar a um único índice sem evidências.

O `loadgen` registra o tempo monotônico decorrido desde o início da execução no
payload durante a preparação de cada publicação, antes da chamada `Publish`.
O assinante subtrai esse valor do tempo monotônico decorrido até observar cada
`DELIVER`; não compara relógios de hosts diferentes e não altera o wire
protocol. A média usa todas as
amostras válidas. P50/P95/P99 usam nearest-rank; são exatos até o limite do
reservatório e, acima dele, calculados sobre uma amostra uniforme limitada de
até 1.000.000 observações globais. O orçamento separado de amostras por
assinante é dividido entre os assinantes e totaliza no máximo 1.000.000; se
houver mais assinantes que amostras disponíveis, seus percentis ficam sem
amostras e `percentile_samples` é zero. Consulte
`latency_percentile_samples` ao interpretar os percentis agregados e
`subscriber_metrics[].latency.percentile_samples` para cada assinante.

Essa latência é uma observação ponta a ponta no processo de carga — não é RTT,
confirmação de consumo nem medida isolada do broker. Publicações perdidas não
produzem amostra; entregas duplicadas, se observadas, contam como observações
distintas. O timestamp acrescentado ao payload também aumenta seu tamanho. Zero
amostras significa que não houve entrega mensurável, não latência zero.

## Alvos experimentais sugeridos (não exigência da Etapa 1)

- No **localhost** e em carga leve, observar p95 de entrega baixo (por exemplo, **abaixo de 50 ms** como hipótese de experimento), a ajustar conforme hardware/Go/JSON.
- Com B1 inativo, buscar failover na **ordem de poucos segundos** com heartbeat de 500 ms e timeout de 1800 ms; testar e relatar resultados em vez de prometer máximo.
- Com um publicador agressivo, preservar fluxo do publicador saudável e demonstrar contabilização dos descartes. Não estabelecer limiar de fairness sem baseline.

Metas acima são **pontos de partida para avaliação acadêmica**; se testes falharem, registrar condições e justificar mudanças.

## Formato mínimo para CSV/JSON

CSV `results.csv`:

```csv
scenario,run_id,started_at,duration_ms,publishers,subscribers,topic,topics,offered,sent,received,rate_limited,latency_samples,latency_percentile_samples,latency_unmeasured,latency_mean_ms,latency_p50_ms,latency_p95_ms,latency_p99_ms,subscriber_metrics_json,go_version,goos,goarch,cpu_count,gomaxprocs,note
fanout,exp-001,2026-11-18T12:00:00-03:00,15000,1,20,leilao/lances,leilao/lances,3000,3000,2890,0,2890,2890,0,3.2,3.0,8.9,15.0,"[{""client_id"":""loadgen-sub-0"",""received"":145,""latency"":{""samples"":145,""percentile_samples"":145,""mean_ms"":3.1,""p50_ms"":3,""p95_ms"":8.5,""p99_ms"":12}}]",go1.x,windows,amd64,8,1,illustrative
```

Os números são **meramente ilustrativos**; nunca apresentá-los como medição real. O campo CSV `subscriber_metrics_json` contém o resumo estruturado por assinante. No JSON, a mesma informação está em `subscriber_metrics`.

## Integridade da medição

- `message_id` mede unicidade e duplicatas, mas não torna entrega confiável.
- Envio UDP bem-sucedido apenas significa que o sistema operacional aceitou tentativa local.
- Latência one-way entre hosts requer relógios sincronizados; esta implementação mede dentro do mesmo processo e não deve ser interpretada como latência entre máquinas.
- Relatar intervalos de aquecimento, número de rodadas, percentis por assinante, e perda de observações.
- Métricas de `NO_SUBSCRIBERS` e `RATE_LIMITED` não equivalem a falha da rede; são resultados esperados de política.
