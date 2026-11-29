# Tratamento local: Prata no S3 -> JSONs Gold no S3

Execute `etl unificada/tratamento_unificado.py` no computador depois de terminar
a limpeza dos CSVs para `prata/`. O comando processa o historico disponivel uma
vez e publica todos os JSONs das dashboards em `gold/`, no mesmo bucket.
Nao precisa de Lambda, agendamento ou download manual dos CSVs.

```powershell
python -m pip install boto3 mysql-connector-python tzdata
python 'D:\MonitOre-python\etl unificada\tratamento_unificado.py' --bucket SEU_BUCKET
```

Use as credenciais AWS locais, em `~/.aws/credentials` ou variaveis de ambiente.
Para credenciais temporarias, inclua `AWS_SESSION_TOKEN`. Para escolher um perfil,
configure `AWS_PROFILE` antes de executar. A conta precisa estar ativa.

O programa carrega `.env.dev` e `.env` da raiz do projeto sem sobrescrever as
variaveis existentes. Configure `DB_HOST`, `DB_USER`, `DB_PASSWORD`,
`DB_DATABASE` e, se necessario, `DB_PORT` para consultar os cadastros e os limites
reais no MySQL. O banco precisa ser acessivel a partir do computador.

Com `--sem-banco`, nao consulta o MySQL e usa hostnames encontrados nos processos,
sem os cadastros e limites reais. Os indicadores que dependem desses dados
podem ficar incompletos; prefira a execucao normal para alimentar as dashboards.

Tambem aceita `--s3` com o bucket definido em `S3_BUCKET`:

```powershell
python 'D:\MonitOre-python\etl unificada\tratamento_unificado.py' --s3
```

O programa lista todas as paginas de `prata/` e le somente arquivos cujo nome
termina em `_hardware.csv` ou `_processos.csv`, sem diferenciar maiusculas.
Inclui os nomes `*_CAPTURA_*.csv` e `*_LIMPEZA_*.csv` e todas as subpastas.
Os CSVs originais permanecem intactos. Os JSONs agregados sao recalculados;
Isaac tambem consulta o JSON Gold anterior para mesclar o historico.

Para filtrar uma torre, use `--prefixo-prata 'prata/PC1/'`. Esse filtro tambem
restringe o historico usado para recalcular os JSONs agregados do bucket.
Use o prefixo completo `prata/` para atualizar os indicadores de todas as torres.
`--data-referencia YYYY-MM-DD` define a data de referencia do panorama.

Permissoes AWS: `s3:ListBucket` no bucket para `prata/`, `s3:GetObject` em
`prata/*` e `gold/*`, `s3:PutObject` em `gold/*`. Para SSE-KMS, permita o uso
das chaves correspondentes. Os JSONs sao publicados individualmente, sem
transacao entre as dashboards. Se houver falha, o comando termina com erro
e pode ter publicado parte das saidas; execute novamente depois da correcao.
Uma entrada sem capturas gera erro antes de publicar qualquer JSON.

O historico e carregado em memoria; o consumo de RAM cresce com a quantidade
de CSVs e leituras. Espere a limpeza terminar antes de iniciar o lote.
Nao execute outra instancia escrevendo os mesmos JSONs simultaneamente.
O comando nao altera gatilhos do S3: qualquer notificacao ja configurada para
`gold/` continua sendo acionada pelas novas gravacoes.

A copia em `lambda/tratamento_unificado.py` e o ZIP continuam destinados ao
deploy `prata/ -> ouro/`. Para o fluxo local com destino `gold/`, use o arquivo
de `etl unificada/` indicado acima. O modo de pastas locais com `--silver`,
`--gold` e `--ouro` tambem continua disponivel, sem `--bucket` ou `--s3`.
