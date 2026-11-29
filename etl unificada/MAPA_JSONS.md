# Mapa dos JSONs do tratamento unificado

Originais consultados: `etl_separada/jeff/tratamento-jeff.py`, `etl_separada/amanda/tratamento-amanda.py`, `etl_separada/duda/tratamento-duda.py`, `etl_separada/arthur/tratamento-arthur.py` e `etl_separada/isaac/etl_pipeline-isaac.py`.

Os caminhos abaixo sao relativos a `gold/`. Os campos foram inventariados com dados de teste de 30 dias e comparados com os scripts separados. `[]` indica registros de uma lista. Listas vazias mantem a estrutura do contrato. Valores opcionais podem ser `null`.

Sao 14 arquivos de nome fixo, mais os arquivos datados e `latest.json` por hostname do Jeff e `ultimas-24h.json` por hostname do Isaac. Os dois caminhos de Jeff recebem o mesmo payload. O historico compartilhado preserva as colunas originais da Silver, acrescenta identificacao e classificacao; campos adicionais da captura tambem permanecem.

## Isaac - dashboard preditiva

### `{HOSTNAME}/ultimas-24h.json`

O hostname do caminho e do conteudo fica em MAIUSCULAS, conforme o pipeline
original. No unificado, o prefixo e `gold/` (local e S3). No pipeline separado
do Isaac, o padrao era `ouro/`; ajuste o caminho configurado no consumidor.
O `torre_handler` continua exclusivo do Jeff; use a execucao completa ou
`lambda_handler`/`lote_handler` para incluir a saida do Isaac.

- `$`: `schemaVersion`, `origem`, `geradoEm`, `hostname`, `intervaloSegundos`, `hardware`, `processos`.
- `$.hardware[]`: `rodada`, `hostname`, `dataHora`, `cpuTotalPct`, `ramTotalPct`, `discoTotalPct`, `qtdProcessos`; `ramTotalMb` quando disponivel.
- `$.processos[]`: `rodada`, `hostname`, `dataHora`, `pid`, `processo`, `procCpuGlobalPct`, `procRamPct`, `procRamMb`; `procCpuAbsolutaPct` e `procDiscoIoMbs` quando disponiveis.

Regras preservadas do Isaac:

- `schemaVersion=1` e `origem="EC2-ETL"`, como no contrato original.
- Hardware: ultimas 24 horas. Processos: ultimas 6 horas, com amostragem de
  aproximadamente 5 minutos, incluindo a rodada mais recente.
- As janelas usam como referencia a ultima leitura de hardware, conforme o
  original; nao significam necessariamente as ultimas horas do relogio atual.
- Datas convertidas do fuso da captura para UTC (`Z`). Valores ausentes de
  componentes desativados permanecem `null`.
- Mescla com o JSON anterior; deduplica hardware por instante e processos por
  instante/PID. Renumera as rodadas de forma continua pela ordem dos instantes.
- Exclui PID 0 e `System Idle Process`, conforme a regra do Isaac.
- A captura atual nao produz `PROC_DISCO_IO_MBS`. O JSON inclui `procDiscoIoMbs`
  apenas se a coluna vier preenchida na Silver; nao inventa medicao de disco.

Configuracoes opcionais: `HORAS_OURO` (24), `HORAS_PROCESSOS_OURO` (6),
`PASSO_PROCESSOS_MIN` (5; zero desativa amostragem) e `FUSO_CAPTURA`
(`America/Sao_Paulo`, ou `MONITORE_FUSO_CAPTURAS` como alternativa).

Como agora ha merge com a Gold anterior, a role S3 tambem precisa permitir
`s3:GetObject` em `gold/*/ultimas-24h.json`, alem da leitura da Silver e escrita
na Gold. Somente arquivo inexistente e tratado como primeira execucao;
erros de permissao ou conexao interrompem essa etapa para permitir repeticao.
JSON sintaticamente corrompido e recriado, seguindo o original do Isaac.

Verificacao: `python -m unittest discover -s tests -p test_tratamento_isaac.py -v`.

## Jeff - dashboard de torre

### `PC1/latest.json`

Tambem salvo em `{hostname}/AAAA/MM/DD/{hostname}_AAAAMMDD-HHMMSS.json`.

- `$`: `alertasDiarios`, `barrasAlertas`, `capturadoEm`, `componentes`, `componentesMonitorados`, `geradoEm`, `historico`, `hostname`, `identificador`, `torre`.
- `$.componentesMonitorados[]`: `componente`, `status`, `valor`.
- `$.torre`: `codigo`, `hostname`, `id`, `mineradora`, `nome`.
- `$.componentes`: `cpu`, `disco`, `ram`.
- `$.componentes.cpu`: `alerta`, `cor`, `corLimite`, `critico`, `label`.
- `$.componentes.ram`: `alerta`, `cor`, `corLimite`, `critico`, `label`.
- `$.componentes.disco`: `alerta`, `cor`, `corLimite`, `critico`, `label`.
- `$.barrasAlertas`: `cor`, `data`, `dataIso`, `fim`, `inicio`, `limites`, `periodo`, `totais`.
- `$.alertasDiarios`: `cores`, `datas`, `exemplo`, `limites`, `serie`.
- `$.alertasDiarios.serie`: `cpu`, `disco`, `ram`.
- `$.alertasDiarios.limites`: `cpu`, `disco`, `ram`.
- `$.alertasDiarios.cores`: `cpu`, `disco`, `ram`.
- `$.historico[]`: `alerta`, `componente`, `critico`, `dataHora`, `mineradora`, `status`, `valor`.


## Amanda - processos

### `processos_atencao.json`

- `$`: `atualizado_em`, `kpis`, `processos`, `processos_que_exigem_atencao`, `resumo`, `status_pcs`.
- `$.resumo`: `atencao`, `criticos`, `normais`, `processos_com_alertas`, `processos_monitorados`.
- `$.kpis`: `pcs_atencao`, `pcs_criticos`, `pcs_que_exigem_atencao`, `processos_atencao`, `processos_criticos`, `processos_monitorados`, `processos_normais`, `total_pcs_monitorados`.
- `$.processos[]`: `cor`, `ids_mineradoras_afetadas`, `ids_pcs_afetados`, `ids_torres_afetadas`, `mineradoras_afetadas`, `nivel`, `nivel_atual`, `ocorrencias`, `pcs_afetados`, `pico_cpu_pct`, `pico_ram_mb`, `pico_ram_pct`, `primeira_ocorrencia`, `processo`, `torres_afetadas`, `ultima_ocorrencia`.
- `$.processos_que_exigem_atencao[]`: `codigo_torre`, `componente`, `cor`, `id_torre`, `mineradora`, `nivel`, `nivel_atual`, `ocorrencias`, `pc_industrial`, `pcs_afetados`, `pico_cpu_pct`, `pico_ram_mb`, `pico_ram_pct`, `primeira_ocorrencia`, `processo`, `torre`, `torres_afetadas`, `ultima_captura_torre`, `ultima_ocorrencia`, `valor_componente`.
- `$.processos_que_exigem_atencao[].ultima_captura_torre`: `cpu_pct`, `data`, `data_hora`, `hora`, `ram_mb`, `ram_pct`.
- `$.status_pcs[]`: `CODIGO_TORRE`, `COR`, `DATA_HORA_ULTIMA_CAPTURA`, `DATA_ULTIMA_CAPTURA`, `HORA_ULTIMA_CAPTURA`, `ID_MINERADORA`, `ID_PC_INDUSTRIAL`, `ID_TORRE`, `MINERADORA`, `NOME_TORRE`, `OBSERVACAO`, `PC_INDUSTRIAL`, `STATUS_PC`, `TOTAL_REGISTROS_PROCESSO`.


## Amanda e Arthur - historico compartilhado

### `historico_processos.json`

- `$[]`: `CODIGO_TORRE`, `COR`, `DATA`, `DATA_HORA`, `HORA`, `ID_MINERADORA`, `ID_PC_INDUSTRIAL`, `ID_TORRE`, `MINERADORA`, `NIVEL`, `NIVEL_CPU`, `NIVEL_RAM`, `NOME_TORRE`, `PC_INDUSTRIAL`, `PID`, `PROCESSO`, `PROC_CPU_ABSOLUTA_PCT`, `PROC_CPU_GLOBAL_PCT`, `PROC_RAM_MB`, `PROC_RAM_PCT`, `RODADA`.


## Duda - Panorama Operacional

### `PANORAMA_TORRES.json`

- `$[]`: `CRESCIMENTO_PREOCUPANTE`, `DADOS_SUFICIENTES`, `ID_PC`, `ID_TORRE`, `MINERADORA`, `MONITORAMENTO_ATIVO`, `NIVEL_PREVISTO`, `NOME_TORRE`, `PC_INDUSTRIAL`, `PREVISAO_ALERTA_15D`, `PREVISAO_ATENCAO_15D`, `PREVISAO_CRITICO_15D`, `PRIORIDADE_TORRE`, `SOB_PRESSAO`, `STATUS_GERAL`, `ULTIMA_ATUALIZACAO`.

### `PANORAMA_ANALISE_COMPONENTES.json`

- `$[]`: `COMPONENTE`, `CRESCIMENTO_PREOCUPANTE`, `DADOS_SUFICIENTES`, `DATA_HORA_ULTIMA_LEITURA`, `DIAS_ATE_ATENCAO`, `DIAS_ATE_CRITICO`, `DIAS_EXIBICAO_ATENCAO`, `DIAS_EXIBICAO_CRITICO`, `EXIBIR_TABELA`, `ID_PC`, `ID_TORRE`, `LIMITE_ATENCAO_PCT`, `LIMITE_CRITICO_PCT`, `MEDIA_4_SEMANAS_PCT`, `MEDIA_ATUAL_PCT`, `MINERADORA`, `NOME_TORRE`, `PC_INDUSTRIAL`, `PREVISAO_ATENCAO_15D`, `PREVISAO_CRITICO_15D`, `PRIORIDADE`, `SITUACAO_PREVISAO`, `SOB_PRESSAO`, `STATUS_ATUAL`, `TENDENCIA_PP_SEMANA`, `ULTIMO_CONSUMO_PCT`, `VARIACAO_PP`.


## Arthur - dashboard gerencial

### `historico_hardware.json`

- `$[]`: `CODIGO_TORRE`, `CPU_TOTAL_PCT`, `DATA`, `DATA_HORA`, `DISCO_TOTAL_PCT`, `HORA`, `ID_MINERADORA`, `ID_PC_INDUSTRIAL`, `ID_TORRE`, `MINERADORA`, `NOME_TORRE`, `PC_INDUSTRIAL`, `QTD_PROCESSOS`, `RAM_TOTAL_MB`, `RAM_TOTAL_PCT`, `RODADA`.

### `resumo_hardware.json`

- `$[]`: `CODIGO_TORRE`, `CPU_MAX_PCT`, `CPU_MEDIA_PCT`, `CPU_MIN_PCT`, `DISCO_MAX_PCT`, `DISCO_MEDIA_PCT`, `DISCO_MIN_PCT`, `ID_PC_INDUSTRIAL`, `MINERADORA`, `NOME_TORRE`, `PC_INDUSTRIAL`, `RAM_MAX_PCT`, `RAM_MEDIA_PCT`, `RAM_MIN_PCT`, `TOTAL_REGISTROS`.

### `status_pcs.json`

- `$[]`: `CODIGO_TORRE`, `DATA_HORA_ULTIMA_CAPTURA`, `DATA_ULTIMA_CAPTURA`, `HORA_ULTIMA_CAPTURA`, `ID_MINERADORA`, `ID_PC_INDUSTRIAL`, `ID_TORRE`, `MINERADORA`, `NOME_TORRE`, `OBSERVACAO`, `PC_INDUSTRIAL`, `STATUS_PC`.

### `status_torres.json`

- `$[]`: `CODIGO_TORRE`, `ID_MINERADORA`, `ID_TORRE`, `MINERADORA`, `NOME_TORRE`, `OBSERVACAO`, `PCS`, `STATUS_TORRE`.

### `saude_mineradoras.json`

- `$[]`: `ACAO`, `ALERTAS_HOJE`, `ALERTAS_ONTEM`, `COMPONENTE_MAIS_ALERTA`, `COMPONENTE_MAIS_ALERTA_QTD`, `ESTADO`, `ID_MINERADORA`, `MINERADORA`, `OBSERVACAO`, `TORRES_ATENCAO`, `TORRES_CRITICAS`, `TORRES_DESCONHECIDAS`, `TORRES_NORMAIS`, `TOTAL_TORRES`, `VARIACAO_ALERTAS`.

### `alertas.json`

- `$[]`: `CODIGO_TORRE`, `COMPONENTE`, `CONFIRMADA_EM`, `DATA`, `HORA`, `ID_ALERTA`, `ID_MINERADORA`, `ID_PC_INDUSTRIAL`, `ID_TORRE`, `LIMITE_ATENCAO`, `LIMITE_CRITICO`, `MINERADORA`, `NOME_TORRE`, `PC_INDUSTRIAL`, `PRIMEIRA_LEITURA`, `QUANTIDADE_LEITURAS`, `TIPO_ALERTA`, `TORRE`, `VALOR`, `VALORES_JANELA`.

### `alertas_diarios.json`

- `$[]`: `COMPONENTE`, `DATA`, `ID_MINERADORA`, `MINERADORA`, `QUANTIDADE`, `TIPO_ALERTA`.

### `processos_destaque.json`

- `$[]`: `CPU_PCT`, `DATA_HORA`, `ID_PC_INDUSTRIAL`, `MINERADORA`, `PC_INDUSTRIAL`, `PID`, `PROCESSO`, `RAM_MB`, `RODADA`.

### `resumo_gerencial.json`

- `$`: `ALERTAS_ATENCAO`, `ALERTAS_CRITICOS`, `ALERTAS_HOJE`, `ALERTAS_ONTEM`, `ATUALIZADO_EM`, `MINERADORAS_CRITICAS`, `TORRES_ATENCAO`, `TORRES_CRITICAS`, `TORRES_DESCONHECIDAS`, `TORRES_NORMAIS`, `TOTAL_MINERADORAS_MONITORADAS`, `TOTAL_PCS_MONITORADOS`, `TOTAL_TORRES_MONITORADAS`.

### `dashboard.json`

- `$`: `alertas_diarios`, `atualizado_em`, `kpis`, `mineradoras`, `processos_destaque`, `status_pcs`, `status_torres`.
- `$.kpis`: `ALERTAS_ATENCAO`, `ALERTAS_CRITICOS`, `ALERTAS_HOJE`, `ALERTAS_ONTEM`, `ATUALIZADO_EM`, `MINERADORAS_CRITICAS`, `TORRES_ATENCAO`, `TORRES_CRITICAS`, `TORRES_DESCONHECIDAS`, `TORRES_NORMAIS`, `TOTAL_MINERADORAS_MONITORADAS`, `TOTAL_PCS_MONITORADOS`, `TOTAL_TORRES_MONITORADAS`.
- `$.mineradoras[]`: `ACAO`, `ALERTAS_HOJE`, `ALERTAS_ONTEM`, `COMPONENTE_MAIS_ALERTA`, `COMPONENTE_MAIS_ALERTA_QTD`, `ESTADO`, `ID_MINERADORA`, `MINERADORA`, `OBSERVACAO`, `TORRES_ATENCAO`, `TORRES_CRITICAS`, `TORRES_DESCONHECIDAS`, `TORRES_NORMAIS`, `TOTAL_TORRES`, `VARIACAO_ALERTAS`.
- `$.status_torres[]`: `CODIGO_TORRE`, `ID_MINERADORA`, `ID_TORRE`, `MINERADORA`, `NOME_TORRE`, `OBSERVACAO`, `PCS`, `STATUS_TORRE`.
- `$.status_pcs[]`: `CODIGO_TORRE`, `DATA_HORA_ULTIMA_CAPTURA`, `DATA_ULTIMA_CAPTURA`, `HORA_ULTIMA_CAPTURA`, `ID_MINERADORA`, `ID_PC_INDUSTRIAL`, `ID_TORRE`, `MINERADORA`, `NOME_TORRE`, `OBSERVACAO`, `PC_INDUSTRIAL`, `STATUS_PC`.
- `$.alertas_diarios[]`: `COMPONENTE`, `DATA`, `ID_MINERADORA`, `MINERADORA`, `QUANTIDADE`, `TIPO_ALERTA`.
- `$.processos_destaque[]`: `CPU_PCT`, `DATA_HORA`, `ID_PC_INDUSTRIAL`, `MINERADORA`, `PC_INDUSTRIAL`, `PID`, `PROCESSO`, `RAM_MB`, `RODADA`.

