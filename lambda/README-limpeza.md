# Limpeza alinhada a captura e ao tratamento unificados

Codigo: `lambda/limpeza_unificada.py`. O mesmo arquivo funciona localmente
e como Lambda. Entrada: CSVs da captura unificada. Saida: CSVs Silver que
alimentam todas as dashboards do tratamento unificado (Jeff, Amanda, Duda
e Arthur). A limpeza nao calcula status, limites de alerta ou previsoes.

## Contrato dos CSVs

Separador `;`, UTF-8 com BOM e datas `DD/MM/AAAA`, horas `HH:MM:SS`.

| Tipo | Colunas obrigatorias |
| --- | --- |
| Hardware | `RODADA`, `PC_INDUSTRIAL`, `DATA`, `HORA`, `CPU_TOTAL_PCT`, `RAM_TOTAL_PCT`, `RAM_TOTAL_MB`, `DISCO_TOTAL_PCT`, `QTD_PROCESSOS` |
| Processos | `RODADA`, `PC_INDUSTRIAL`, `DATA`, `HORA`, `PID`, `PROCESSO`, `PROC_CPU_ABSOLUTA_PCT`, `PROC_CPU_GLOBAL_PCT`, `PROC_RAM_PCT`, `PROC_RAM_MB` |

Colunas adicionais sao preservadas para o historico compartilhado da Gold.
O hostname mantem a caixa original para corresponder ao cadastro do MySQL.
Datas e horarios mantem o fuso usado pela captura, sem conversao nesta etapa.

## Regras

- Identificacao, data/hora, rodada e PID devem ser validos. Nome de processo
  deve estar preenchido. Rodada e PID sao inteiros nao negativos.
- Percentuais ficam entre 0 e 100, exceto a CPU absoluta de processos, que
  pode passar de 100 por usar varios nucleos. Memoria em MB nao tem esse teto.
- Metricas ausentes de componentes desativados permanecem vazias. Inclusive
  `QTD_PROCESSOS` pode ficar vazio quando somente o disco e monitorado.
  Quando preenchida, a quantidade deve ser inteira e nao negativa.
- Aceita virgula decimal; rejeita valores negativos, infinitos e NaN.
- Remove linhas invalidas e duplicatas dentro de cada arquivo. A chave de
  hardware e PC/data/hora/rodada; processos acrescentam PID e nome. Fica a
  primeira linha valida de cada chave. Nao remove leituras de arquivos
  diferentes nesta etapa.
- Ordena por data/hora, PC, rodada, PID e processo; preserva todo o periodo
  de captura para as medias e previsoes calculadas na etapa seguinte.
- CSV de processos sem registros continua valido e mantem o cabecalho.
- Cabecalho ausente, duplicado ou sem nome gera erro sem publicar o arquivo.
  Quantidades de entradas, validas, invalidas e duplicadas sao retornadas;
  na Lambda tambem sao registradas no CloudWatch.

## Execucao local

Na raiz do projeto:

```powershell
python '.\lambda\limpeza_unificada.py' --entrada '.\capturas' --saida '.\silver'
python '.\etl unificada\tratamento_unificado.py' --silver '.\silver' --gold '.\gold'
```

A limpeza aceita os arquivos `*_CAPTURA_HARDWARE.csv` e
`*_CAPTURA_PROCESSOS.csv` da captura local, inclusive simulada. Grava os
nomes equivalentes `*_LIMPEZA_*.csv`, reconhecidos pelo tratamento.
Tambem aceita os nomes novos `*_hardware.csv` e `*_processos.csv`, mantendo-os.
Percorre subpastas e preserva a estrutura. Caso a saida fique dentro da entrada,
ela e excluida da leitura para evitar processar a propria Silver.

Os arquivos da captura nao sao alterados. A Silver deve ser uma pasta diferente;
cada arquivo local e publicado por substituicao apos escrita completa.
Um erro pode deixar outros arquivos do lote ja publicados; nao ha transacao
entre hardware e processos. Somente execute sobre lotes que a captura fechou.

## Lambda e S3

Handler: `limpeza_unificada.lambda_handler`. Runtime Python 3.13.
Gatilho: `ObjectCreated`, prefixo `bronze/`, sufixo `.csv`.

Exemplo: `bronze/PC1/2026/11/28/PC1_20261128-120000_hardware.csv` vira
`prata/PC1/2026/11/28/PC1_20261128-120000_hardware.csv` no mesmo bucket.
Somente a camada muda. Para o bucket `monitore2026`, o fluxo da limpeza e
`monitore2026/bronze/` -> `monitore2026/prata/`.
O tratamento da Lambda ainda usa `silver/` -> `gold/` e precisa ser ajustado
para `prata/` -> `ouro/` antes de conectar as duas funcoes.
JSONs de manifesto e objetos fora da Bronze sao ignorados.

Role: logs no CloudWatch, `s3:GetObject` e `s3:GetObjectVersion` em
`arn:aws:s3:::SEU_BUCKET/bronze/*`, `s3:PutObject` em
`arn:aws:s3:::SEU_BUCKET/prata/*`. Para SSE-KMS, permita tambem o uso da chave.
Nao precisa de MySQL, senha ou chaves AWS no codigo; usa a role da funcao.
Boto3 ja vem no runtime da Lambda.

Memoria inicial: 256 MB; timeout: 120 segundos. Ajuste ao tamanho dos CSVs,
pois cada arquivo e carregado em memoria. Hardware e processos sao independentes;
o tratamento deve ser executado quando os arquivos desejados estiverem na Silver.
Um erro de leitura/escrita propaga para permitir nova tentativa.

Repetir a mesma entrada gera o mesmo conteudo no destino. Use as chaves unicas
da captura: sobrescrever uma mesma chave Bronze com diferentes versoes pode
causar processamento fora de ordem. O par de arquivos nao e publicado como
uma transacao unica.

Gerar pacote na raiz do projeto:

```powershell
Compress-Archive -LiteralPath '.\lambda\limpeza_unificada.py' -DestinationPath '.\lambda\limpeza_unificada.zip' -Force
```

O ZIP contem somente o codigo, sem credenciais. Esta alteracao nao publica
a funcao na AWS nem altera os gatilhos existentes.

## Verificacao

```powershell
python -m unittest discover -s tests -p test_limpeza_unificada.py -v
python -m unittest discover -s tests -p test_pipeline_unificado.py -v
```

O teste local de integracao escreve lotes usando a captura unificada, passa
pela limpeza e executa o tratamento para gerar os JSONs. O teste S3 valida
captura -> Bronze -> limpeza -> Prata. Usam dados ficticios,
cadastros simulados e S3 em memoria; nao coletam hardware nem acessam AWS/MySQL.
