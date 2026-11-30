# Etapa 3 — campanha experimental

Executar na raiz do projeto, com portas UDP 9001 e 9002 livres. Os scripts compilam executáveis próprios e encerram somente os processos iniciados por eles. Cada campanha tem diretório exclusivo; os resultados antigos permanecem intactos.

1. `go test ./... -count=1` e `go vet ./...`.
2. `powershell -NoProfile -ExecutionPolicy Bypass -File docs/etapa3/scripts/executar-todos.ps1 -Piloto` (não usar resultados do piloto como definitivos).
3. Após conferir piloto, `powershell -NoProfile -ExecutionPolicy Bypass -File docs/etapa3/scripts/executar-todos.ps1`.
4. `python -m pip install matplotlib` e `python docs/etapa3/scripts/analisar.py docs/etapa3/campanhas/<identificador>`.

W01: 81 execuções (3 taxas, 3 números de assinantes, 3 distribuições, 3 repetições). W02: 3. W03: 6. W04: 3. W04 usa publicador B2, assinantes B1, falha aproximadamente 20 s após START, retorno aproximadamente 40 s. O marcador é a solicitação de parada; timeline registra também confirmação. Logs periódicos são preservados; parada forçada não garante resumo final nem contabilização do último intervalo. Verificar PEER_SYNC separadamente; não inferir sincronização apenas pelo reinício. Métricas ausentes de recuperação não equivalem a zero. Percentis dos gráficos são médias de percentis por execução, não percentis agrupados. Taxas são observadas, não garantias. Registrar tamanho de payload/datagrama se medido; não inventar valores. Comparar W03 saudável baseline versus saudável com agressor. Revisar resultados e logs antes de concluir sobre perdas e fairness.
