# Decisões complementares, incompatibilidades e riscos

**Leia antes de entregar instruções ao Codex.** A Etapa 1 **não está incorreta em sua essência** e pode ser implementada em Go. Entretanto, há combinações de propriedades que não podem ser garantidas simultaneamente e lacunas que o código precisa tratar. Abaixo: **decisão da Etapa 1**, **limitação técnica**, **proposta deste pacote** e o que deve ser validado pela equipe.

## D01 — "Transmissão não pode cair" versus UDP best effort

- **Etapa 1:** priorizar disponibilidade do **serviço**, UDP, mensagens voláteis, entrega best effort e failover com restauração de inscrições.
- **Limitação:** UDP não estabelece conexão nem garante entregas, e o failover leva algum tempo. É impossível garantir simultaneamente "todos sempre recebem tudo" e descartar mensagens sob sobrecarga. A frase da narrativa refere-se à continuidade da **experiência de serviço**, não garantia formal de cada datagrama.
- **Proposta:** medir **tempo de interrupção detectada**, **tempo de re-inscrição** e **primeira publicação recebida após falha**, admitindo perda na janela. Mensagens com assinantes conhecidos recebem tentativa de encaminhamento, não confirmação de consumo. Escrever isso no relatório e documentação.
- **Impacto:** nenhuma mudança arquitetural. Essencial para evitar promessas incorretas.
- **Situação:** interpretação recomendada; confirmá-la com professor se exigir "zero downtime" literalmente.

## D02 — Broker 1 reinicia e perde o catálogo volátil

- **Etapa 1:** B1 coordena criação/exclusão, B2 guarda cópia, não há persistência, e no retorno há `PEER_SYNC`.
- **Lacuna:** se B1 morre, reinicia sem memória e passa a coordenar antes de consultar B2, **apaga logicamente a visão do catálogo**. B2 pode conter a única cópia de tópicos sobrevivente.
- **Proposta:** B1 em restart recebe snapshot de B2 **antes de aceitar mutações** e cria novo `catalog_epoch`; B2 reiniciado recupera de B1. Se ambos perderem memória, o catálogo anterior é irrecuperável sem persistência — coerente com o tradeoff. Se B2 tinha estado desatualizado antes da falha de B1, mudanças mais recentes podem ser perdidas.
- **Impacto:** detalhamento importante para recuperação, sem terceiro broker nem banco.
- **Situação:** **VALIDADO**.

## D03 — O que significa sucesso ao criar/excluir tópicos?

- **Etapa 1:** B1 organiza o catálogo, B2 sincroniza usando confirmações e retransmissões limitadas; falha de B1 impede mutações.
- **Lacuna:** se B1 aplicou a mutação mas `TOPIC_UPDATE` ou ACK se perdeu, o cliente deve receber `OK`, `ERROR` ou `INCONCLUSIVE`?
- **Proposta para simplificar o projeto:** `OK` significa **commit local no B1**. Replicação é assíncrona, com retry e `PEER_SYNC` até convergir. Para request vindo de B2, B1 devolve seu resultado; se B2 perde resposta, o cliente pode receber `INCONCLUSIVE`. A aplicação não deve assumir réplica instantaneamente sincronizada.
- **Alternativa válida:** `OK` apenas após ACK da réplica; se peer estiver indisponível, degrada disponibilidade de administração de tópicos. Este pacote **não** escolheu a alternativa porque a Etapa 1 enfatiza continuidade do serviço e atualização assíncrona do estado.
- **Situação:** **VALIDADO**.

## D04 — "Publicador tem ciência" com NO_SUBSCRIBERS sobre UDP

- **Etapa 1/enunciado:** publicação sem inscritos é descartada e o publicador deve saber; notificação NO_SUBSCRIBERS recebe ACK e retry limitado; falta de resposta é inconclusiva.
- **Limitação:** mesmo com três tentativas, todos os datagramas do aviso podem se perder; não existe garantia absoluta de ciência. Também é possível que a visão de interesse remoto esteja desatualizada.
- **Proposta:** `Publish` retorna após tentativa de envio UDP (sem ACK de sucesso). `NO_SUBSCRIBERS` é **evento assíncrono**, correlacionado por `request_id`/`message_id`, ACKado automaticamente pela biblioteca. Retries limitados aumentam a probabilidade de ciência. Ausência do aviso **não significa** que havia inscritos. Testes devem verificar a tentativa de ciência e o comportamento no caso de timeout.
- **Situação:** **VALIDADO**.

## D05 — JSON UDP e tamanho do catálogo

- **Etapa 1:** um JSON compacto por datagrama, rejeitar publicações acima de limite, PEER_SYNC de catálogos.
- **Risco:** catálogos crescentes podem não caber num único datagrama. Fragmentação IP degrada previsibilidade e confiabilidade.
- **Proposta:** limite de **1200 bytes no envelope serializado**; `PUBLISH/DELIVER` acima do limite são rejeitados, mas **somente o controle `PEER_SYNC`** usa várias mensagens, cada uma em seu datagrama, com `sync_id`, número de parte e retry. Não altera o princípio um JSON/datagrama.
- **Situação:** **VALIDADO**.

## D06 — "Fila drop-oldest" e isolamento real

- **Etapa 1:** limitar taxa por publicador, buffers limitados e descartar dados antigos; evitar que cliente agressivo prejudique outros.
- **Risco:** **uma única fila global** com drop-oldest pode deixar um produtor agressivo expulsar mensagens de clientes bem-comportados; um único worker bloqueado por assinante lento paralisa o fan-out.
- **Proposta:** rate limiter independente + fila de entrada por publicador + despacho justo + fila individual por assinante. Aplicar drop-oldest a **dados** e nunca descartar silêncio de controle. Medir fairness para verificar se realmente funciona.
- **Situação:** **VALIDADO**.

## D07 — Sem persistência: reinício simultâneo e perda de estado

- **Etapa 1:** mensagens e sessões apenas em memória; B2 copia catálogo de B1.
- **Consequência:** se os dois brokers perdem memória, não é possível restaurar catálogo anterior ou inscrições de **clientes que não reconectem**, sem persistência. A biblioteca de um cliente vivo pode repor suas **inscrições desejadas** quando um tópico voltar a existir; não recria automaticamente tópicos apagados.
- **Proposta:** *documentar essa limitação e testar o caso; não introduzir banco, WAL, quorum ou serviço externo*.
- **Situação:** **VALIDADO**.

## D08 — Identidade de sessões UDP sem autenticação

- **Etapa 1:** `client_id` + endereço UDP + heartbeat.
- **Risco:** origem de UDP pode ser falsificada em redes não confiáveis; reuso de ID pode conflitar. Isso não é uma pilha de segurança para Internet pública.
- **Proposta:** testes em localhost, conferência de endereço do peer fixo e sessões por cliente; nenhuma promessa de autenticação. Segurança de produção está fora do escopo.
- **Situação:** **VALIDADO**.

## D09 — Exclusão de tópico e canais de subscribers

- **Etapa 1:** `DELETE_TOPIC` elimina tópicos, inscrições e pendências; não define aviso de deleção aos clientes de terceiros.
- **Risco:** um assinante remoto pode não descobrir instantaneamente que seu tópico foi removido. Adicionar `TOPIC_DELETED` mudaria o protocolo.
- **Proposta:** no broker remover estado e filas ainda pendentes; após reconexão a tentativa de re-assinar tópico excluído retorna `TOPIC_NOT_FOUND`, que biblioteca expõe. Não acrescentar novo tipo de mensagem no MVP sem aprovação.
- **Situação:** **VALIDADO**.

## D10 — Métricas e metas acadêmicas

- **Enunciado:** testar vários clientes, extrair métricas de desempenho e posteriormente criar gráficos.
- **Proposta:** registrar p50/p95/p99, taxa de entrega **observada**, perda/descartes, fairness e failover. Metas numéricas são **hipóteses locais de avaliação**, não SLA nem requisito docente; consultar `docs/METRICAS.md`.
- **Situação:** **VALIDADO**.

## D11 — Janela limitada de idempotência de controle

- **Contrato:** controle deve reutilizar `request_id`, sofrer retry finito e ser idempotente dentro de uma janela delimitada, sem prometer execução única para falhas arbitrárias.
- **Escolha de implementação:** o broker guarda a resposta por chave (`type`, origem UDP, `request_id`) em cache limitado e configurável; os defaults são TTL de 20 s e capacidade de 1024 entradas, já propostos no modelo de dados. A mesma capacidade limita `NO_SUBSCRIBERS` pendentes, evitando fila de controle ilimitada. O retry que esgota tentativas retorna `ErrInconclusive` localmente.
- **Impacto:** uma repetição dentro da janela devolve a resposta original sem reaplicar a mutação. Após expiração/evicção, não há promessa de deduplicação; o cache nunca cresce sem limite.
- **Situação:** implementado em T004; defaults revisáveis por flag, não requisito docente.

## D12 — Snapshot de B2 não pode apagar catálogo já confirmado em B1

- **Contexto:** durante a convergência inicial, B2 pode emitir um `PEER_SYNC`
  de catálogo vazio antes de receber uma criação recém-confirmada por B1.
- **Escolha de implementação:** B1 aceita snapshot de catálogo de B2 somente
  quando ainda não possui revisão nem tópicos locais. Assim, um B1 recém-
  reiniciado e vazio pode recuperar o catálogo sobrevivente de B2 (D02), mas
  um snapshot atrasado ou vazio não apaga uma mutação já confirmada pelo
  coordenador.
- **Impacto:** preserva a autoridade de B1 sem persistência, mantendo a
  recuperação proposta em D02. Não altera o protocolo nem acrescenta broker.
- **Verificação:** `TestBrokerOneDoesNotReplaceEstablishedCatalogWithEmptyPeerSnapshot`
  e `TestTwoUDPBrokersForwardOnlyForKnownRemoteInterest`.
- **Situação:** implementado após falha intermitente identificada durante a
  execução do roteiro de testes.

## D13 — Perfil de carga reprodutível no runtime Windows observado

- **Contexto:** cargas UDP no Windows com Go 1.26.1 reproduziram crash fatal em
  `encoding/json` durante `Client.readLoop`. A falha decorre da regressão
  upstream de corrupção no recebimento UDP do runtime Windows, registrada em
  `golang/go#78041` e corrigida no Go 1.26.2; não é uma falha do parser JSON do
  middleware.
- **Escolha de execução:** usar Go 1.26.2 ou mais recente no Windows. `-gomaxprocs 1`
  mantém o perfil de carga documentado/reproduzível, mas não corrige a falha
  do runtime antigo. Registrar versão do Go, SO e hardware em testes de carga.
- **Impacto:** não altera protocolo ou semântica Pub/Sub; a disponibilidade
  depende de usar o runtime corrigido para ensaios UDP sob carga.
- **Verificação:** o cenário burst documentado falhou sob Go 1.26.1 e passou
  sob Go 1.26.2 (10.487 publicações oferecidas/enviadas, 51.940 entregas e
  7.889 eventos de rate limit nesta execução); `go test ./...` também passou
  com Go 1.26.2.
- **Situação:** workaround e evidência registrados; a correção pertence ao
  runtime Go.

## D14 — Múltiplos tópicos nas CLIs de demonstração e carga

- **Contexto:** o broker e `pkg/pubsub.Client` já suportam múltiplos tópicos
  simultâneos; `cmd/demo` e `cmd/loadgen` aceitavam somente um `-topic` por
  invocação, dificultando demonstrar esse comportamento numa execução.
- **Escolha:** adicionar `-topics` como lista separada por vírgulas, mantendo
  `-topic` para compatibilidade. `cmd/demo` executa a operação solicitada em
  cada tópico e mantém inscrições simultâneas no modo `sub`. `cmd/loadgen`
  inscreve cada consumidor em todos os tópicos e distribui publicações em
  round-robin entre eles.
- **Impacto:** não altera protocolo, catálogo, brokers ou semântica best effort.
  Uma invocação de `create`/`delete` pode concluir parcialmente se uma operação
  posterior falhar; o catálogo não oferece transação multi-tópico.
- **Origem da escolha:** usuário selecionou ambos os CLIs e a estratégia
  round-robin para carga.
- **Situação:** implementado e validado na tarefa T031; `go test ./...` passou
  e smoke test local confirmou create, subscribe e publish em dois tópicos,
  além de carga round-robin em `cmd/loadgen`.

## D15 — Definição de latência medida pelo loadgen

- **Contexto:** RNF01 exige medir P50/P95/P99, mas o `loadgen` originalmente
  exportava somente contagens e não definia uma medição observada.
- **Escolha:** carimbar o payload do `loadgen` com `run_id` e tempo monotônico
  relativo durante a preparação da publicação, antes da chamada `Publish`; no mesmo processo,
  calcular o intervalo até a observação do `DELIVER`. Exportar média e
  percentis agregados e por assinante. Média usa todas as amostras válidas;
  percentis usam nearest-rank sobre reservatórios limitados a 1.000.000
  amostras globais, com esse limite dividido pelos assinantes.
- **Impacto:** não altera envelope nem wire protocol, mas aumenta o tamanho do
  payload gerado. Mede latência ponta a ponta observada no processo de carga,
  não RTT, confirmação de consumo nem processamento isolado do broker;
  mensagens perdidas não geram amostra, e resultados de percentis acima do
  limite são estimados sobre o reservatório.
- **Verificação:** testes unitários de timestamps, média, percentis, limite do
  reservatório e exportação JSON/CSV; `go test ./...`, `go vet ./...` e smoke
  test com dois brokers passaram. `go test -race ./...` não pôde iniciar porque
  CGO está desabilitado e não há compilador C disponível no ambiente.
- **Situação:** implementado e validado em T033.

## D16 — Semântica das taxas de throughput

- **Contexto:** RNF02 pede taxas de processamento, tentativas, recebimento e
  descartes; o broker já mantém contadores, mas eles não eram expostos como
  taxas, e o `loadgen` só exportava contagens.
- **Escolha:** o `cmd/broker` calcula deltas por janela de aproximadamente um
  segundo e taxas médias desde o início do processo. O `loadgen` calcula
  publicações ofertadas/enviadas por segundo e entregas efetivamente observadas
  por segundo sobre `load_duration_ms`, incluindo estatísticas por assinante e
  publicador identificada no payload.
- **Limite semântico:** sucesso no envio UDP não comprova recepção. O broker
  não mede `DELIVER` recebido, pois o protocolo não tem ACK de dados; esse valor
  vem dos assinantes do `loadgen`. `dropped_events_per_sec` agrega eventos de
  descarte por causa e fila, não publicações únicas; as causas são exportadas
  separadamente.
- **Impacto:** sem mudanças no protocolo ou na semântica Pub/Sub. O payload do
  `loadgen` recebe o identificador do publicador para atribuir entregas
  observadas; isto só altera mensagens da ferramenta de carga.
- **Verificação:** testes unitários de deltas/janelas e exportação, `go test
  ./...`, `go vet ./...` e smoke test de dois brokers passaram. O smoke test
  observou taxas positivas no `loadgen` JSON/CSV e nos logs dos dois brokers.
  `go test -race ./...` não pôde compilar: CGO requer `gcc`, ausente no
  ambiente.

## D17 — Métricas do workload de rajadas intermitentes

- **Contexto:** W02 pede um publicador agressivo que envia rajadas intermitentes
  enquanto outros mantêm uma taxa baixa estável, permitindo comparar latência,
  recebimentos e descartes. O `loadgen -scenario burst` anterior era contínuo
  e exportava somente resumos da execução inteira.
- **Escolha:** preservar `burst` e adicionar `intermittent-burst`. O publicador
  0 envia a cada 1 ms durante 1 segundo e pausa durante 1 segundo; os demais
  publicam a cada 20 ms continuamente. O resultado separa contagens, taxas,
  entregas observadas e latência por publicador nas fases `burst` e `quiet`.
- **Limite:** a fase de uma entrega deriva do instante monotônico da publicação,
  não do momento em que o DELIVER chegou. A última fase pode ser parcial e o
  UDP best effort pode produzir zero amostras; isso não significa latência zero.
- **Impacto:** somente o gerador e os formatos de saída/documentação mudam; não
  há alteração no envelope UDP ou na semântica Pub/Sub. Um timestamp adicional
  é colocado apenas no payload interno que o `loadgen` gera para etiquetar a
  fase.
- **Verificação:** testes unitários cobrem alternância, duração parcial,
  atribuição por publicador/fase e exportação JSON/CSV; `go test ./...` e
  `go vet ./...` passaram. O reteste real com dois brokers, cinco publicadores
  e vinte assinantes em Go 1.26.2 executou 12 s: 8.391 PUBLISH ofertados e
  enviados, 83.800 DELIVER observados e 4.201 eventos `RATE_LIMITED`. O
  publicador agressivo ofertou 5.995 eventos na fase `burst` e zero em `quiet`;
  os quatro publicadores estáveis publicaram nas duas fases e tiveram amostras
  de latência observadas. Uma tentativa prévia em Go 1.26.1 terminou com
  `0xc0000005`, consistente com D13. `go test -race ./cmd/loadgen` não pôde
  executar porque CGO está desabilitado no ambiente.
- **Situação:** implementado em T036.

## Recomendação de revisão pela equipe

Antes de Codex finalizar `T016–T019`, aprovar explicitamente **D02 e D03**. As demais decisões são esclarecimentos que podem ser implementados enquanto a equipe testa. Se professor solicitar uma garantia incompatível com UDP + dados descartáveis, registrar a alteração em uma nova versão da spec e da constituição antes de mexer no código.
