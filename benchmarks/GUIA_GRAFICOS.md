# Graficos de desempenho da Etapa 3

Os graficos sao gerados offline a partir dos resultados da campanha. Eles nao
alteram o middleware nem o protocolo UDP. Execute a analise depois de coletar
os resultados W01-W04:

```powershell
python -m pip install -r benchmarks/requirements.txt
python benchmarks/campanhas/scripts/analyze.py benchmarks/campanhas/results/<yyyymmdd-hhmmss>
```

O analisador le `result.csv` ou `result.json` em cada diretorio de execucao.
Se ambos existirem, combina os campos e processa aquela execucao uma vez. Ele
tambem lê os logs dos brokers e os dados de failover registrados no JSON. Os
PNG sao gravados em `<campanha>/charts/`; tabelas normalizadas ficam em
`charts/data/`.

## Graficos produzidos

| Arquivo | Pergunta respondida | Indicadores e leitura |
|---|---|---|
| `throughput-vs-load.png` | Como o recebimento observado muda com a carga e o posicionamento dos assinantes? | `deliver_received_per_sec` por taxa alvo e quantidade de assinantes; linhas representam B1, B2 e distribuicao mista. |
| `latency-percentiles.png` | Como a latencia observada muda com a carga? | P50, P95 e P99 por taxa, quantidade de assinantes e posicionamento. |
| `fanout-scaling.png` | Como o fan-out cresce quando ha mais assinantes? | Entregas observadas/s e taxa de entrega para a taxa alvo mais representada na campanha (em empate, 100 publicacoes/s). |
| `participant-fairness.png` | Como as taxas variam entre publicadores e assinantes? | Boxplots de envios observados por publicador e entregas observadas por assinante em W02/W03, comparando rajada, baseline e carga com agressor. |
| `burst-broker-timeseries.png` | O que os brokers observam durante uma rajada? | Publicacoes aceitas, tentativas de DELIVER, rate limit e descartes por intervalo, somados entre brokers, para cada W02. |
| `failover-recovery.png` | Quanto tempo os estagios observados de failover levam? | Medianas por execucao para deteccao, restauracao da inscricao e primeira entrega depois da restauracao. |

Quando disponiveis, os intervalos sombreados nos graficos W01 mostram o
minimo-maximo entre repeticoes. Para latencia, cada valor e o percentil medido
dentro de uma execucao; a linha central e a mediana desses percentis entre
repeticoes, nao um percentil recalculado sobre mensagens agrupadas.

## Limites de interpretacao

- `publish_sent_per_sec` mede envios UDP locais aceitos pela API; nao confirma
  recebimento. Use `deliver_received_per_sec` para recebimentos observados.
- Latencia e uma observacao ponta a ponta no processo do `loadgen`; nao e RTT
  nem latencia isolada do broker.
- `deliver_attempted_per_sec` mede tentativas de envio do broker, nao entregas
  confirmadas.
- Descartes por fila e eventos/s podem contar filas distintas; nao interprete
  sua soma como publicacoes unicas perdidas.
- O eixo temporal da rajada e relativo ao primeiro intervalo de log do broker,
  nao ao inicio exato da carga. Cada linha agregada combina os dois brokers.
- A recuperacao e calculada apenas quando ha amostras W04. Falta de dados nao
  significa recuperacao de zero milissegundos. Os segmentos medianos podem nao
  somar exatamente a mediana total, pois sao calculados por estagio.
- Cada execucao deve ser identificada por `run_id`; compare configuracoes
  equivalentes e registre ambiente, taxa alvo, assinantes e repeticoes.
- Cada coleta recebe um diretorio com identificador `yyyymmdd-hhmmss`.
  Analisar novamente a mesma pasta reproduz os graficos a partir das mesmas
  amostras. Uma coleta nova pode produzir valores diferentes, mas isso nao e
  garantido, pois a variacao depende do ambiente e da execucao.

O analisador pula graficos sem amostras e emite um aviso explicito. Consulte
`docs/METRICAS.md` para as definicoes das metricas e
`benchmarks/GUIA_CAMPANHA.md` para executar a campanha completa.
