# Etapa 3 — campanha experimental

Executar na raiz do projeto, com portas UDP 9001 e 9002 livres. Os scripts compilam executáveis próprios e encerram somente os processos iniciados por eles. Cada campanha recebe um identificador `yyyymmdd-hhmmss` e fica em `benchmarks/campanhas/results/`.

1. `go test ./... -count=1` e `go vet ./...`.
2. `powershell -NoProfile -ExecutionPolicy Bypass -File benchmarks/campanhas/scripts/run_campaign.ps1 -Piloto` (não usar resultados do piloto como definitivos).
3. Após conferir piloto, `powershell -NoProfile -ExecutionPolicy Bypass -File benchmarks/campanhas/scripts/run_campaign.ps1`.
4. `python -m pip install -r benchmarks/requirements.txt` e `python benchmarks/campanhas/scripts/analyze.py benchmarks/campanhas/results/<yyyymmdd-hhmmss>`.

W01: 81 execuções (3 taxas, 3 números de assinantes, 3 distribuições, 3 repetições). W02: 3. W03: 6. W04: 3. W04 usa publicador B2, assinantes B1, falha aproximadamente 20 s após START, retorno aproximadamente 40 s. O marcador é a solicitação de parada; timeline registra também confirmação. Logs periódicos são preservados; parada forçada não garante resumo final nem contabilização do último intervalo. Verificar PEER_SYNC separadamente; não inferir sincronização apenas pelo reinício. Métricas ausentes de recuperação não equivalem a zero. Nos gráficos, cada percentil é calculado dentro da execução e a linha central mostra a mediana entre execuções; isso não é um percentil agrupado. Taxas são observadas, não garantias. Registrar tamanho de payload/datagrama se medido; não inventar valores. Comparar W03 saudável baseline versus saudável com agressor. Revisar resultados e logs antes de concluir sobre perdas e fairness. Veja `GUIA_GRAFICOS.md` para indicadores e limitações.
