# Relatório final — Middleware Pub/Sub UDP para interação ao vivo

## 1. Resumo da solução

Este projeto implementa o Cenário C — Interação ao Vivo com um middleware Pub/Sub em Go, usando JSON sobre UDP. A solução contém:

- dois brokers UDP fixos, nas portas locais `9001` e `9002`;
- Broker 1 como coordenador exclusivo da criação e exclusão de tópicos;
- Broker 2 como réplica e como broker de dados para tópicos já conhecidos;
- biblioteca Go pública em `pkg/pubsub`;
- interface de linha de comando para demonstração em `cmd/demo`;
- gerador de carga e exportação em CSV/JSON em `cmd/loadgen`;
- scripts reprodutíveis de carga e gráficos em `benchmarks/campanhas`;
- catálogo, sessões e inscrições em memória, sem banco ou armazenamento externo.

A implementação segue a arquitetura aprovada na Etapa 1: desacoplamento por tópicos, escalabilidade por fan-out, dois brokers fixos, mensagens de dados voláteis e recuperação por sessão. Não foram incorporados TCP, WebSocket, banco de dados, Redis, autenticação de produção, descoberta dinâmica de serviços ou eleição distribuída.

## 2. Arquitetura final

```text
Aplicação Go / demo / loadgen
        |
        | biblioteca pkg/pubsub
        v
Cliente UDP ----> Broker 1 ----> catálogo coordenado
   |                   <----UDP peer---->
   +--> failover ---> Broker 2 ----> réplica + pub/sub local
                        |
                        v
              assinantes UDP locais
```

Cada datagrama contém um único envelope JSON da versão 1. O limite total é de 1200 bytes no conteúdo JSON serializado. `PUBLISH`, `DELIVER`, `FORWARD_PUBLICATION` e `RATE_LIMITED` são melhores esforços: não possuem ACK positivo de entrega nem retransmissão de dados.

As operações de controle usam `request_id`, retry limitado e cache de idempotência. Quando uma resposta não é confirmada dentro do limite, a biblioteca expõe `INCONCLUSIVE`; isso não significa que a operação foi revertida.

Os dois brokers trocam heartbeat, interesses, atualizações de catálogo e snapshots paginados com `PEER_SYNC`. O encaminhamento cruzado é feito somente para interesses conhecidos no broker remoto. Uma publicação recebida por `FORWARD_PUBLICATION` é entregue apenas aos assinantes locais do receptor e não retorna ao broker de origem.

## 3. Cenário implementado

O Cenário C — Interação ao Vivo — foi escolhido porque representa uma carga de eventos em que poucos publicadores podem gerar atualizações para muitos participantes, com rajadas e necessidade de baixa latência. Como o enunciado admite perda de mensagens individuais, a equipe priorizou continuidade do serviço, fan-out e isolamento de sobrecarga, em vez de persistência ou entrega garantida. Essa escolha torna UDP e o modelo Pub/Sub coerentes com o problema, mas não seria adequada para eventos que precisem ser auditáveis ou obrigatoriamente entregues.

Os principais requisitos de comportamento são:

- publicação e inscrição por tópico;
- criação e exclusão dinâmica de tópicos;
- catálogo coordenado por B1;
- continuidade de publicação e inscrição em tópicos conhecidos quando B1 cai;
- migração da biblioteca cliente para o outro broker e restauração das inscrições desejadas;
- rate limiting separado por publicador;
- fila limitada por publicador e assinante;
- descarte `drop-oldest` apenas em dados transitórios;
- isolamento entre assinante lento e assinantes saudáveis;
- métricas de processamento, descarte, taxa, latência observada e recuperação.

## 4. Decisões de projeto e defesa

### 4.1 UDP e entrega best effort

UDP foi mantido porque a arquitetura aprovada exige transporte sem confiança em entrega. Isso reduz acoplamento e evita transformar a comunicação de dados em uma sessão confiável cara e desnecessária para eventos descartáveis.

A defesa da decisão é que o projeto garante observabilidade e tentativas limitadas, mas não promete entrega completa. `PUBLISH sent` significa que o socket local aceitou o datagrama; `DELIVER received` representa apenas a observação real no processo assinante.

### 4.2 Duas instâncias fixas

Dois brokers reduzem a complexidade operacional e permitem demonstrar replicação e failover sem introduzir eleição, quorum ou descoberta automática. B1 continua coordenando o catálogo; B2 evita que a falha de B1 derrube o caminho de pub/sub em tópicos já conhecidos.

O tradeoff é que o catálogo não é durável e pode ser perdido se ambos reiniciarem sem memória. Essa consequência é explícita e não foi escondida com persistência adicional.

### 4.3 Controle confiável e dados best effort

Somente controle usa ACK/retry. `PUBLISH` e `DELIVER` não são retransmitidos. Essa separação mantém a latência do caminho de dados baixa e limita o custo de correlação.

Um `OK` de criação/exclusão confirma o commit local no coordenador B1, não a recepção imediata da réplica em B2. A réplica converge assincronamente por ACK, retry e `PEER_SYNC`.

### 4.4 Ausência de inscritos

Quando não há inscritos conhecidos, o broker descarta a publicação e tenta enviar `NO_SUBSCRIBERS` com correlação e ACK limitado. O aviso melhora a ciência do publicador, mas não pode garantir ciência absoluta sobre UDP.

### 4.5 Isolamento por filas e rate limiting

O sistema separa:

- token bucket por publicador;
- fila de entrada por publicador;
- fila individual por assinante;
- despacho justo dos eventos transitórios.

Assim, um assinante lento pode perder mensagens da própria fila sem bloquear os demais, e o publicador agressivo deve ser limitado sem alterar diretamente o envio dos participantes saudáveis.

O tradeoff é perda adicional sob rajada ou fila cheia. O projeto usa descarte `drop-oldest`, mantendo os eventos mais recentes.

### 4.6 Failover transparente na biblioteca

A biblioteca conhece os dois endereços, faz HEARTBEAT e muda de broker quando o ativo não responde. Antes de emitir `BrokerChanged`, re-registra o cliente e tenta restabelecer as inscrições desejadas.

Publicações anteriores à troca não são retransmitidas. Durante a migração, pode haver perda de dados, como esperado em UDP. O objetivo é restaurar o serviço e o estado de inscrição, não garantir continuidade absoluta.

## 5. Implementação concluída

As tarefas T001–T039 estão concluídas no backlog. A implementação inclui:

- protocolo v1 e validação do limite de 1200 bytes;
- sessões, heartbeat e expiração;
- catálogo dinâmico;
- inscrições locais;
- token bucket por publicador;
- filas finitas e drop-oldest;
- publicação local e entre brokers;
- `NO_SUBSCRIBERS`, `RATE_LIMITED` e controle idempotente;
- `PEER_HEARTBEAT`, interesse remoto e `PEER_SYNC`;
- failover da biblioteca;
- APIs de tópicos, inscrição e publicação;
- CLI de demonstração e carga multi-tópico;
- métricas, CSV/JSON e gráficos offline;
- documentação de execução e rastreabilidade.

## 6. Validação funcional

Os testes automatizados foram executados no repositório:

- `go test ./... -count=1`: aprovado;
- `go vet ./...`: aprovado;
- smoke test com dois brokers em processos separados: aprovado;
- testes de carga demonstraram publicações, entregas observadas, limitação e failover.

`go test -race ./...` não pôde ser executado nesta máquina porque o ambiente não disponibilizou o compilador C exigido pelo CGO. Essa limitação está registrada e não foi apresentada como aprovação do detector de corridas.

Os ensaios locais exigiram Go compatível com o runtime UDP do Windows. Os registros da campanha usam Go `1.27.4` em Windows/amd64, com 12 processadores lógicos.

## 7. Campanha de desempenho avaliada

Os resultados abaixo são de uma execução por configuração registrada em `benchmarks/campanhas/results/20261130-210414/` — não são médias de repetições. A campanha completa é configurada para repetir cenários, mas os dados desta pasta são uma amostra local única. O ambiente registrado foi Windows/amd64, Go 1.27.4, 12 processadores lógicos e `GOMAXPROCS=12`. Portanto, os números não são requisitos do enunciado, SLA ou garantia de produção.

| Cenário | Carga | DELIVER recebidos / esperados | Taxa recebida | Média | P95 | P99 | Entrega observada |
|---|---|---:|---:|---:|---:|---:|---:|
| W01 — fan-out leve | 1 publicador, 20 assinantes, 20 pub/s | 6.000 / 6.000 | 399,997/s | 0,064 ms | 0,591 ms | 0,785 ms | 100% |
| W02 — rajada | 5 publicadores, 20 assinantes; 1 agressor | 359.540 / 527.760 | 5.992,318/s | 0,322 ms | 1,084 ms | 1,640 ms | 68,126% |
| W03 — baseline | 1 publicador, 20 assinantes, 50 pub/s | 60.000 / 60.000 | 999,997/s | 0,059 ms | 0,572 ms | 0,731 ms | 100% |
| W03 — com agressor | 2 publicadores, 20 assinantes; 1 agressor | 179.700 / 347.920 | 2.994,987/s | 0,073 ms | 0,567 ms | 0,798 ms | 51,650% |
| W04 — failover B1 | publicador em B2, 20 assinantes inicialmente em B1 | 58.379 / 60.000 | 972,977/s | 0,076 ms | 0,548 ms | 0,766 ms | 97,298% |

O denominador representa as entregas aplicáveis conforme publicações enviadas e assinaturas ativas; a taxa recebida conta eventos `DELIVER` observados pelo loadgen, não confirmações do broker. `sent` significa que o sistema operacional aceitou o envio UDP local, não que os brokers ou assinantes receberam a publicação. A latência é medida no processo de carga, do timestamp inserido antes de `Publish` até a observação do `DELIVER`; não é RTT nem uma medida isolada do broker.

### 7.1 W01 — fan-out

Com um publicador oferecendo 20 mensagens/s e 20 assinantes, as 300 publicações produziram 6.000 entregas observadas, uma por assinante. Não houve descarte por taxa e todos os pares publicador-assinante observaram as mensagens esperadas. A latência agregada foi de:

- média: 0,064 ms;
- P50: 0 ms;
- P95: 0,591 ms;
- P99: 0,785 ms.

Os maiores P95 individuais ficaram abaixo de 0,754 ms. O resultado indica bom comportamento em carga leve no localhost.

### 7.2 W02 — rajada

Com cinco publicadores — quatro saudáveis e um agressor — houve 26.388 publicações enviadas localmente e 359.540 de 527.760 entregas aplicáveis observadas (68,126%). A oferta agressora gerou 8.411 notificações de `RATE_LIMITED`. A taxa observada foi de 5.992,318 entregas/s.

Os publicadores saudáveis continuaram enviando a 50 mensagens/s cada. O agressor ofereceu aproximadamente 239,85 mensagens/s e recebeu limitação conforme a política. Os resultados sustentam o mecanismo de isolamento por publicador, ainda que o ambiente tenha perdido 31,874% das entregas esperadas nessa execução.

O P95 agregado foi 1,084 ms e o P99 foi 1,640 ms, ainda abaixo de 2 ms nesta campanha. Os P95 individuais dos 20 assinantes ficaram entre aproximadamente 0,989 ms e 1,132 ms.

### 7.3 W03 — fairness

No baseline, o publicador saudável enviou 3.000 publicações e seus 20 assinantes observaram 60.000 entregas. Com um agressor, o publicador saudável enviou 2.999 publicações e seus assinantes observaram as 59.980 entregas esperadas (100% para esse fluxo); o P95 desse publicador passou de 0,5717 ms para 0,5966 ms, aumento de aproximadamente 4,4%. O agressor enviou 14.397 publicações e recebeu 8.411 notificações `RATE_LIMITED`. Apesar da boa preservação do fluxo saudável nessa execução, o cenário combinado perdeu 48,350% do total de entregas aplicáveis, principalmente no fluxo agressor. Portanto, o resultado sustenta a eficácia do isolamento para o participante saudável, mas não sustenta entrega completa sob sobrecarga.

Essa comparação é uma observação de uma execução por configuração, não uma estimativa estatística da variação de latência nem prova de fairness para qualquer carga.

### 7.4 W04 — failover

A parada de B1 foi solicitada aproximadamente 20 segundos após o início da carga. Usando o marcador de solicitação de parada registrado pela campanha como referência, os clientes detectaram a falha entre 1,323 e 1,334 s depois e restauraram as inscrições no B2 entre 1,324 e 1,338 s. Os assinantes observaram o primeiro `DELIVER` entre 2 ms e 19 ms após a restauração.

Foram observadas 58.379 entregas de 60.000 entregáveis esperadas na janela completa, ou 97,298%. A latência agregada foi:

- média: 0,076 ms;
- P95: 0,548 ms;
- P99: 0,766 ms;
- 20 trocas de broker registradas.

O tempo total entre o marcador de parada e a primeira entrega após recuperação variou de 1,338 a 1,356 s (1.338–1.356 ms). A campanha registrou 20 trocas de broker e 2,702% de perda na janela completa. Isso demonstra recuperação automática, mas também uma interrupção perceptível e perda de mensagens durante a transição. O intervalo usa o marcador de solicitação, não uma medição física exata do instante em que o processo parou; é uma amostra local, não um limite máximo de failover nem prova de zero downtime.

## 8. Tradeoffs do projeto final

Os tradeoffs abaixo são parte das decisões centrais da solução. Eles não são
problemas a serem resolvidos por componentes externos: são escolhas coerentes
com o enunciado e com o custo que a equipe decidiu aceitar.

### 8.1 Disponibilidade do serviço versus entrega de cada publicação

**Escolha:** manter `PUBLISH` e `DELIVER` best effort sobre UDP.

**Benefício:** menor complexidade no caminho de dados, latência baixa e nenhuma
espera por ACK de todos os assinantes. Publicações permanecem independentes
e uma publicação lenta não bloqueia outra.

**Custo:** datagramas podem se perder por saturação, troca de broker ou falha
da rede local. Não há replay, persistência, ordenação global ou deduplicação
obrigatória. O projeto otimiza a continuidade do serviço, não a entrega total
de eventos.

**Como foi defendido:** latências baixas e disponibilidade do processo foram
priorizadas porque o Cenário C é voltado a interação ao vivo. Perda de eventos
transitórios é aceita, enquanto o estado lógico necessário às operações de
controle é tratado separadamente.

### 8.2 Simplicidade da arquitetura versus replicação de catálogo

**Escolha:** usar exatamente dois brokers fixos, com B1 coordenando o catálogo
e B2 mantendo uma cópia assíncrona.

**Benefício:** não há eleição distribuída, descoberta ou cluster dinâmico.
B2 continua atendendo tópicos conhecidos quando B1 falha, e o projeto continua
demonstrável em dois processos locais.

**Custo:** não existe garantia imediata de consistência do catálogo. A
confirmação de uma mutação significa commit local em B1, não sincronização
instantânea em B2. O destino pode continuar com estado antigo durante o retry
ou `PEER_SYNC`.

**Como foi defendido:** o custo de consenso foi considerado desproporcional
ao escopo acadêmico. A arquitetura preserva uma autoridade clara para mutações,
enquanto a réplica converge por mecanismos de retry, versão e snapshot.

### 8.3 Continuidade parcial versus catálogo durável

**Escolha:** manter catálogo, sessões e inscrições em memória, sem banco ou
WAL.

**Benefício:** execução local simples, sem dependência externa e sem transformar
eventos voláteis em dados persistentes.

**Custo:** se B1 perde memória e reinicia com B2 vivo, recupera o catálogo
sobrevivente deste último; se ambos reiniciarem vazios, o catálogo anterior
não pode ser reconstruído. Inscrições desejadas podem ser restauradas pela
biblioteca somente para tópicos que existam novamente.

**Como foi defendido:** persistência foi deliberadamente excluída. O projeto
priorizou os dois brokers fixos e o failover em memória. O custo foi explicitado
em decisões D02 e D07, em vez de oferecer uma recuperação absoluta não
implementada.

### 8.4 Controle confiável versus desacoplamento de dados

**Escolha:** aplicar ACK, retry limitado e idempotência apenas às operações de
controle; não retransmitir dados.

**Benefício:** operações administrativas podem detectar duplicatas e convergir
dentro de uma janela definida. Publicações não sofrem reenvio automático nem
aumentam arbitrariamente a carga.

**Custo:** ACKs ausentes podem terminar em `INCONCLUSIVE`. Isso não informa
se a mutação remota foi aplicada, revertida ou apenas perdeu a resposta. A
existência de três tentativas não torna o protocolo UDP confiável.

**Como foi defendido:** é mais seguro retornar estado desconhecido do que
converter timeout em sucesso ou erro confirmado. O limite de retry evita
retentativas indefinidas e mantém o processo bounded.

### 8.5 Throughput versus isolar participantes

**Escolha:** usar token bucket por publicador, fila de entrada por publicador
e fila individual por assinante.

**Benefício:** um cliente agressivo pode ser rejeitado sem bloquear diretamente
os participantes saudáveis. Um assinante lento perde somente mensagens da
própria fila limitada e não interrompe o fan-out dos demais.

**Custo:** publicações acima da taxa são notificadas ou descartadas, e filas
saturadas aplicam `drop-oldest`. O sistema sacrifica a completude de eventos
para manter processamento justo e limitar memória.

**Como foi defendido:** no cenário com público consumidor e rajadas
heterogêneas, manter o sistema responsivo é mais importante do que acumular
publicações em memória sem limite. W02/W03 verificam esse isolamento.

### 8.6 Justiça versus latência e memória

**Escolha:** dividir o processamento entre filas pequenas e executar despacho
fair sem bloquear o caminho por um assinante lento.

**Benefício:** assinantes saudáveis recebem oportunidades de processamento
mesmo sob carga irregular. A memória usada pelas filas transitórias permanece
limitada.

**Custo:** o sistema pode descartar eventos recentes de uma fila saturada,
mesmo sem atrasar todos os outros assinantes. Parte da complexidade também é
gasta em schedule, cache e métricas em vez de um único fan-out imediato.

**Como foi defendido:** uma fila global poderia permitir que um publicador ou
assinante monopolizasse o processamento. O isolamento por participante
preserva o comportamento desejado pelo Cenário C, aceitando perdas mensuráveis.

### 8.7 Datagrama simples versus mensagens grandes

**Escolha:** JSON compacto em datagramas de no máximo 1200 bytes, com
fragmentação de aplicação somente no controle `PEER_SYNC`.

**Benefício:** validação simples, uma única operação por datagrama e menos
risco de fragmentação de dados em nível de aplicação.

**Custo:** publicações grandes são rejeitadas e catálogos grandes requerem
múltiplos datagramas de controle. `PEER_SYNC` torna-se mais complexo e pode
demorar ou ficar incompleto sem uma sincronização nova.

**Como foi defendido:** o limite aumenta previsibilidade em UDP local e evita
um protocolo de streaming arbitrário para dados de interação. `PUBLISH` nunca
usa fragmentação e mantém uma semântica best effort clara.

### 8.8 Failover transparente versus replay

**Escolha:** o cliente detecta falha, registra-se no outro broker e restaura
as inscrições desejadas, mas não reenvida publicações já emitidas.

**Benefício:** o estado da sessão retorna rapidamente sem introduzir persistência
ou ACK de dados. W04 mediu restauração em aproximadamente 1,3 segundo nesta
máquina.

**Custo:** publicações feitas durante a troca podem se perder ou observar uma
janela de inconsistência de interesses. O cliente não pode afirmar que todas as
mensagens anteriores à troca foram entregues.

**Como foi defendido:** replay exigiria armazenamento, correlação durável,
deduplicação e política de retenção. Esses recursos estariam fora do Cenário C
e poderiam esconder a natureza best effort do protocolo.

### 8.9 Observabilidade detalhada versus custo operacional

**Escolha:** contadores por causa, taxa por broker, métricas por assinante e
por publicador, exportação CSV/JSON e gráficos offline.

**Benefício:** permite demonstrar fan-out, justiça, descartes e recuperação
com dados reproduzíveis em vez de alegações qualitativas.

**Custo:** payload e resumo dos testes são maiores, e a interpretação exige
distinguir envios UDP locais de entregas observadas. Métricas também usam
amostragem limitada para percentis.

**Como foi defendido:** a observabilidade é um requisito de avaliação do
projeto. Os números são apresentados com unidade e caveat, não como confirmação
de entrega ou como SLA.

### Resumo comparativo dos principais tradeoffs

| Dimensão priorizada | Dimensão sacrificada | Consequência |
|---|---|---|
| Latência e disponibilidade de serviço | Entrega completa de dados | Publicações podem se perder sem replay |
| Dois brokers simples e fixos | Consistência imediata e durabilidade | Catálogo converge assincronamente e pode desaparecer em reinício simultâneo |
| Controle limitado e correlacionado | Confirmação infinita ou exatamente uma vez | Timeout pode ser inconclusivo |
| Isolamento e justiça | Completude sob fila cheia | Drop-oldest e rate limit são observáveis |
| Failover transparente | Continuidade absoluta das mensagens | Inscrições retornam, dados em trânsito podem se perder |
| Escopo acadêmico sem serviços externos | Recuperação durável e autenticação | Implementação reproduzível, mas não pronta para produção |

## 9. Defesa para apresentação ao professor

Durante a apresentação, as decisões podem ser defendidas pelos seguintes argumentos:

1. **Correto com o enunciado:** a solução mantém exatamente dois brokers, UDP, catálogo coordenado por B1 e dados best effort.
2. **Sem overengineering:** não há banco, consenso, descoberta automática, TCP ou autenticação incompatíveis com o escopo acadêmico.
3. **Separação correta de semânticas:** controle usa ACK e retry; dados não usam ACK nem retransmissão.
4. **Boundedness explícito:** não existem filas ou caches ilimitados no caminho principal, e assinantes lentos são isolados.
5. **Fairness mensurável:** os cenários W02/W03 mostram proteção do publicador saudável sob rajada.
6. **Failover medido:** W04 registra detecção, reinscrição e primeira entrega, sem afirmar zero downtime.
7. **Limites honestos:** mensagens podem ser perdidas, réplica pode convergir depois, e reinício simultâneo não recupera memória apagada.
8. **Reprodutibilidade:** brokers, demo, carga, scripts e análise estão documentados no repositório.

É importante evitar dizer que o sistema é “100% confiável” ou “sem perda”. Os resultados positivos devem ser apresentados como observações locais com as condições do ambiente descritas.

## 10. Como repetir a avaliação

Na raiz do repositório:

```powershell
go test ./... -count=1
go vet ./...
python -m pip install -r benchmarks/requirements.txt
```

Para uma campanha completa:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File benchmarks/campanhas/scripts/run_campaign.ps1
python benchmarks/campanhas/scripts/analyze.py benchmarks/campanhas/results/<campanha>
```

Os procedimentos detalhados estão em:

- `docs/GUIA_EXECUCAO_TESTES.md`;
- `benchmarks/GUIA_CAMPANHA.md`;
- `benchmarks/GUIA_GRAFICOS.md`;
- `docs/METRICAS.md`.

## 11. Conclusão

A solução final implementa a arquitetura proposta para o Cenário C: dois brokers UDP, catálogo coordenado, pub/sub local e remoto, failover na biblioteca, limitação por publicador, filas finitas e métricas observáveis. A defesa principal é a adequação ao perfil de eventos transitórios para muitos consumidores: controle administrativo tem confirmação/retry limitado, enquanto dados privilegiam baixa latência e aceitam perda.

Os resultados delimitam claramente o que foi alcançado: em carga leve, 6.000 de 6.000 entregas foram observadas; no cenário de fairness, o fluxo saudável preservou 100% das entregas esperadas nessa execução, embora o tráfego total combinado tenha perdido quase metade das entregas; no failover, as inscrições foram recuperadas em cerca de 1,3 s, com 2,702% de perda na janela. Assim, a solução demonstra fan-out, isolamento parcial e recuperação, mas não entrega garantida, continuidade sem interrupção nem escalabilidade sem limite. Esses limites são consequências explícitas dos tradeoffs de UDP, memória volátil e dois brokers fixos, e devem fazer parte da apresentação ao professor.
