# MonitOre-python

Pipeline de captura, limpeza, tratamento e publicação de telemetria para o MonitOre.

## Fluxo

1. **Captura** (`captura.py`): coleta CPU/RAM/Disco/processos do PC industrial e gera CSVs `*_CAPTURA_*.csv`.
2. **Ingestão Bronze** (`upload_bronze.py`): envia CSVs de captura para o layout Bronze esperado pelo ETL.
3. **ETL** (`etl_pipeline.py`): lê Bronze, executa `limpeza.py` + `tratamento.py`, grava CSVs tratados na Prata e gera JSON Gold por host em `ouro/<HOSTNAME>/ultimas-24h.json`.
4. **Website** (`MonitOre-website`): consome o JSON Gold via S3/local para a dashboard preditiva.

## Instalação

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
```

## Variáveis de ambiente (padronizadas)

Use `DB_*` como padrão. `captura.py` e `tratamento.py` também aceitam `MYSQL_*` para compatibilidade.

| Variável | Uso | Obrigatória |
|---|---|---|
| `DB_HOST` / `MYSQL_HOST` | Host MySQL | sim |
| `DB_PORT` / `MYSQL_PORT` | Porta MySQL | não (3306) |
| `DB_USER` / `MYSQL_USER` | Usuário MySQL | sim |
| `DB_PASSWORD` / `MYSQL_PASSWORD` | Senha MySQL | sim |
| `DB_NAME` / `MYSQL_DATABASE` | Banco | não (`monitore`) |

> Segurança: não há senha hardcoded. Configure as variáveis de ambiente antes de rodar captura/tratamento/ETL.

## 1) Captura local

```bash
# Exemplo
set DB_HOST=localhost
set DB_USER=root
set DB_PASSWORD=...
set DB_NAME=monitore
python captura.py
```

Saída: `DD-MM-YYYY_HH-MM-SS_CAPTURA_HARDWARE.csv` e `..._CAPTURA_PROCESSOS.csv`.

## 2) Ingestão para Bronze (a)

O ETL espera este layout:

```text
bronze/captura/hardware/<HOST>/AAAA/MM/DD/<IDENT>_CAPTURA_HARDWARE.csv
bronze/captura/processos/<HOST>/AAAA/MM/DD/<IDENT>_CAPTURA_PROCESSOS.csv
```

Upload para S3:

```bash
python upload_bronze.py --dir . --bucket meu-bucket --region us-east-1 --prefixo bronze/captura/
```

Teste local (sem S3), gravando no mesmo layout usado por `etl_pipeline.py --local-root`:

```bash
python upload_bronze.py --dir . --local-root ./dados
```

Opções úteis: `--dry-run`, `--sobrescrever`.

## 3) ETL Bronze -> Prata -> Ouro

S3:

```bash
set S3_BUCKET=meu-bucket
set AWS_REGION=us-east-1
set DB_HOST=...
set DB_USER=...
set DB_PASSWORD=...
set DB_NAME=monitore
python etl_pipeline.py
```

Local:

```bash
python etl_pipeline.py --local-root ./dados
```

Saídas:
- Prata: `prata/<IDENT>_HISTORICO_*.csv`, `RESUMO_*`, `STATUS_PCS`, `ALERTAS`, etc.
- Ouro: `ouro/<HOSTNAME>/ultimas-24h.json` (contrato consumido pelo website).

## Contrato Gold (website)

O website (`PREDITIVA_FONTE=s3`) lê por padrão:

```text
s3://<S3_BUCKET_OURO>/<S3_PREFIXO_OURO || ouro/><HOSTNAME>/ultimas-24h.json
```

O ETL grava por padrão em `OURO_PREFIX=ouro/`. Portanto, mantenha o alinhamento:
- ETL: `OURO_PREFIX=ouro/`
- Website: `S3_PREFIXO_OURO=ouro/` (ou deixe o default do website, que agora é `ouro/`)

Campos principais do JSON:
- `schemaVersion`, `origem`, `geradoEm`, `hostname`, `intervaloSegundos`
- `hardware[]`: `rodada, hostname, dataHora, cpuTotalPct, ramTotalPct, ramTotalMb, discoTotalPct, qtdProcessos`
- `processos[]`: `rodada, hostname, dataHora, pid, processo, procCpuAbsolutaPct, procCpuGlobalPct, procRamPct, procRamMb, procDiscoIoMbs?`

Componentes não configurados são exportados como `null` (não descartam o registro inteiro, desde que exista ao menos uma métrica válida).

## Execução local manual (sem ETL/S3)

```bash
python captura.py
python limpeza.py
python tratamento.py
```

Esse modo gera CSVs locais tratados; para a dashboard preditiva do website, use o ETL para gerar o JSON Gold.
