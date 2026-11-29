# Lambda de tratamento: Prata (prata/) -> Gold (ouro/)

`tratamento_unificado.py` e a copia de deploy do codigo em `etl unificada/`, com os prefixos S3 adaptados para `prata/` e `ouro/`. A copia local continua usando `silver/` e `gold/`.
Gera as saidas de Jeff, Amanda, Duda, Arthur e Isaac, incluindo os dois JSONs
do Panorama e `ouro/{HOSTNAME}/ultimas-24h.json` do Isaac.
Consulte `etl unificada/MAPA_JSONS.md` para os campos por pessoa.

## Publicar no console AWS

1. Crie a funcao com runtime **Python 3.13**, memoria inicial de **1024 MB** e
   timeout de **900 segundos**. Configure concorrencia reservada de **1** para
   serializar os lotes desta funcao.
2. Envie `lambda/tratamento_unificado_prata_ouro.zip`. O ZIP ja inclui o conector MySQL
   em Python puro, sem DLLs Windows. Boto3 e fornecido pelo runtime da Lambda.
3. Handler: **`tratamento_unificado.lambda_handler`**.
4. Configure o ambiente abaixo com os valores reais do banco.
5. Adicione o gatilho S3, no mesmo bucket da limpeza: **criacao de objetos**
   (`s3:ObjectCreated:*`), prefixo **`prata/`**, sufixo **`.csv`**.
   O bucket `monitore2026` usa os prefixos `bronze/`, `prata/` e `ouro/`.
   O console deve adicionar a permissao que permite ao S3 invocar a funcao.
6. Na role de execucao, habilite logs com `AWSLambdaBasicExecutionRole` e
   adicione `permissoes-tratamento.json`, substituindo `SEU_BUCKET`.

| Variavel | Valor |
| --- | --- |
| `DB_HOST` | Endereco do MySQL |
| `DB_PORT` | Porta, normalmente `3306` |
| `DB_USER` | Usuario de leitura dos cadastros e limites |
| `DB_PASSWORD` | Senha do usuario MySQL |
| `DB_DATABASE` | Banco, normalmente `monitore` |
| `MONITORE_FUSO_CAPTURAS` | `America/Sao_Paulo`, ou o fuso real da captura |
| `S3_BUCKET` | Nome do bucket; usado em chamadas manuais/agendadas |

O evento S3 informa o bucket. Nao use `s3://` no nome. A regiao e fornecida
pelo ambiente da Lambda. Nao envie `.env`, credenciais AWS ou chaves SSH no ZIP.
O handler usa as variaveis de ambiente, sem carregar arquivos `.env` locais.

Se o MySQL estiver em rede privada, configure VPC, subnets e security groups
com acesso ao banco. A funcao tambem precisa de acesso ao S3, por endpoint VPC
ou rota adequada. A role em VPC precisa das permissoes de gerenciamento de ENI.
Se os objetos estiverem criptografados com SSE-KMS, permita tambem o uso das
chaves KMS correspondentes. Nenhum desses recursos e criado pelo build.

## Comportamento

Ao entrar um CSV de hardware ou processos em `prata/`, a funcao lista a Silver,
le o historico disponivel, consulta cadastros/limites no MySQL e atualiza todos
os JSONs em `ouro/`, no mesmo bucket. Para Isaac, tambem le o JSON Gold anterior
para mesclar o historico. Objetos em `bronze/` ou `ouro/` nao disparam tratamento
no handler; o gatilho deve ficar restrito a `prata/` para evitar ciclos.

Hardware e processos chegam separadamente. Uma execucao pode ocorrer antes
de o outro CSV chegar; o evento seguinte recalcula com ambos quando disponiveis.
Os JSONs sao publicados individualmente, sem transacao entre as dashboards.
Falhas de banco ou de uma dashboard causam erro para permitir nova tentativa.

Cada evento rele o historico completo em memoria. Os valores de memoria/timeout
sao iniciais: dimensione pelo volume e particione o historico se necessario.
Para alta frequencia, prefira agendamento ou fila para agrupar eventos.
Nao mantenha outra funcao escrevendo os mesmos JSONs simultaneamente.

## Testar e atualizar o pacote

`evento-tratamento-s3.json` e um exemplo para o console: substitua o bucket e
a chave por um CSV que realmente exista. Esse teste acessa seu S3 e seu MySQL
e atualiza a Gold. Para execucao manual sem evento S3, use `{"bucket":"SEU_BUCKET"}`.

Para reconstruir o ZIP apos mudar o codigo unificado, na raiz do projeto:

```powershell
python '.\lambda\build_tratamento.py'
```

O Python local deve ter `mysql-connector-python` instalado. O build sincroniza
o arquivo da pasta `lambda`, inclui as dependencias e registra a versao do
conector e o hash do codigo dentro do ZIP. Nao use apenas o `.py` no console
sem disponibilizar o conector MySQL no pacote ou em uma Layer.

Os testes automatizados usam S3/MySQL simulados. Esta entrega prepara o codigo,
o pacote e a configuracao para revisao; nao publica a funcao nem cria gatilhos.
