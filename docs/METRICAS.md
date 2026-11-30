# Métricas e avaliação (instrumentadas na Etapa 2, analisar na Etapa 3)

## O que medir

`broker.Server.Metrics()` fornece contadores de processamento/tentativa.
`cmd/broker` mantém esses contadores e, quando iniciado com
`-log-throughput-interval`, os transforma em taxas por intervalo de
aproximadamente um segundo. O resumo médio é registrado ao encerrar o processo
mesmo com o log intervalar desligado (padrão). `cmd/loadgen` exporta contagens,
throughput, latência e ambiente em CSV/JSON. Cada execução recebe um `run_id`
automático quando não informado por `-run-id`.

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
| `publish_received_per_sec` | publicações que chegaram ao processamento do broker | PUBLISH/s/broker |
| `publish_accepted_per_sec` | publicações aceitas na fila de entrada do broker | PUBLISH/s/broker |
| `deliver_attempted_per_sec` | tentativas locais de envio DELIVER do broker | tentativas/s/broker; não prova recebimento |
| `deliver_received_per_sec` | eventos DELIVER observados pelo loadgen | eventos/s, agregado e por assinante |
| `publish_offered_per_sec`, `publish_sent_per_sec` | ticks de publicação ofertados e envios UDP aceitos localmente pela API | eventos/s/loadgen |
| `publisher_metrics` | contagens e taxas publicadas/enviadas e entregas observadas associadas por `publisher_id` no payload gerado | por publicador de carga |
| `rate_limited_per_sec`, `no_subscribers_per_sec`, `input_dropped_per_sec`, `output_dropped_per_sec` | descartes por motivo no broker | eventos/s/broker |
| `dropped_events_per_sec` | soma dos quatro contadores de descarte acima | eventos de descarte/s/broker, não mensagens distintas |
| `delivery_write_failures_per_sec` | tentativas DELIVER cujo envio UDP local falhou | falhas/s/broker |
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

No resultado do `loadgen`, `throughput.load_duration_ms` é a janela monotônica
desde o início da preparação dos publishers até o término dos workers. As taxas
`publish_offered_per_sec` e `publish_sent_per_sec` dividem seus contadores por
essa janela; `deliver_received_per_sec` divide as observações DELIVER pelo
mesmo intervalo e conta eventos de todos os assinantes (não IDs de mensagens
distintos). A taxa individual por assinante aparece em
`subscriber_metrics[].deliver_received_per_sec`. `publish_sent` significa
somente que o envio UDP local teve sucesso.
`publisher_metrics[].deliver_received_per_sec` agrega as entregas observadas
por todos os assinantes que correspondem a cada publicador gerado.

O `cmd/broker -log-throughput-interval` registra taxas por janelas de
aproximadamente um segundo; sem a flag, evita essas linhas durante a execução.
Em ambos os modos, registra um resumo médio desde o início do processo ao
encerrar. `publish_accepted_per_sec` mede
enfileiramento para processamento, enquanto `deliver_attempted_per_sec` mede
tentativas de envio; por UDP, o broker não sabe quantos DELIVER chegaram ao
cliente. Use a observação do `loadgen` para `deliver_received_per_sec`.
`dropped_events_per_sec` agrega eventos de causas distintas e pode contar
descartes por fila de vários assinantes; não deve ser interpretado como taxa de
mensagens publicadas únicas perdidas.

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
scenario,run_id,started_at,duration_ms,publishers,subscribers,topic,topics,offered,sent,received,rate_limited,load_duration_ms,publish_offered_per_sec,publish_sent_per_sec,deliver_received_per_sec,latency_samples,latency_percentile_samples,latency_unmeasured,latency_mean_ms,latency_p50_ms,latency_p95_ms,latency_p99_ms,subscriber_metrics_json,publisher_metrics_json,go_version,goos,goarch,cpu_count,gomaxprocs,note
fanout,exp-001,2026-11-18T12:00:00-03:00,15000,1,20,leilao/lances,leilao/lances,3000,3000,2890,0,14990,200.13,200.13,192.80,2890,2890,0,3.2,3.0,8.9,15.0,"[{""client_id"":""loadgen-sub-0"",""received"":145,""deliver_received_per_sec"":9.67,""latency"":{""samples"":145,""percentile_samples"":145,""mean_ms"":3.1,""p50_ms"":3,""p95_ms"":8.5,""p99_ms"":12}}]","[{""client_id"":""loadgen-pub-0"",""offered"":3000,""sent"":3000,""deliveries_received"":2890,""publish_offered_per_sec"":200.13,""publish_sent_per_sec"":200.13,""deliver_received_per_sec"":192.80}]",go1.x,windows,amd64,8,1,illustrative
```

Os números são **meramente ilustrativos**; nunca apresentá-los como medição real. Os campos CSV `subscriber_metrics_json` e `publisher_metrics_json` contêm resumos por assinante e publicador. No JSON, as mesmas informações estão em `subscriber_metrics` e `publisher_metrics`.

## Integridade da medição

- `message_id` mede unicidade e duplicatas, mas não torna entrega confiável.
- Envio UDP bem-sucedido apenas significa que o sistema operacional aceitou tentativa local.
- Latência one-way entre hosts requer relógios sincronizados; esta implementação mede dentro do mesmo processo e não deve ser interpretada como latência entre máquinas.
- Relatar intervalos de aquecimento, número de rodadas, percentis por assinante, e perda de observações.
- Métricas de `NO_SUBSCRIBERS` e `RATE_LIMITED` não equivalem a falha da rede; são resultados esperados de política.

## Graficos da Etapa 3

`benchmarks/campanhas/scripts/analyze.py` le `result.csv` ou `result.json` por
execucao e usa logs dos brokers e detalhes JSON de failover da campanha. Os graficos principais comparam
throughput recebido com carga/numero de assinantes, P50/P95/P99, fan-out,
distribuicoes individuais, atividade de brokers por intervalo em W02 e
estagios observados de recuperacao em W04.

As linhas centrais resumem a mediana entre execucoes dos valores medidos em
cada execucao; faixas mostram o minimo e maximo entre repeticoes. Assim, a
mediana de P95 por execucao nao e um P95 recalculado sobre todas as mensagens.
Dados ausentes geram aviso e nao sao tratados como zero. Consulte
`benchmarks/GUIA_GRAFICOS.md` para nomes dos arquivos, unidades e limites de
interpretacao.
