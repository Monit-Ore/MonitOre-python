"""Limpeza local e Lambda: bronze -> silver mantendo a regra de chaves."""

import csv
import glob
import io
import os
from urllib.parse import unquote_plus

import boto3

PASTA_CAPTURA = "."
PASTA_LIMPEZA = "."
CAMADAS = ("bronze", "silver", "gold")
OBRIGATORIOS = ("RODADA", "PC_INDUSTRIAL", "DATA", "HORA")
INVALIDOS = ("", "NA", "N/A")


def trocar_camada(chave, camada):
    partes = str(chave or "").split("/", 1)
    camada = str(camada or "").lower()
    if (
        len(partes) != 2
        or partes[0] not in CAMADAS
        or camada not in CAMADAS
        or not partes[1]
    ):
        raise ValueError(f"chave invalida: {chave}")
    return f"{camada}/{partes[1]}"


def ler_csv_texto(texto):
    leitor = csv.DictReader(io.StringIO(texto.lstrip("\ufeff")), delimiter=";")
    originais = leitor.fieldnames or []
    colunas = [coluna.strip() if coluna else coluna for coluna in originais]
    dados = [
        {
            nova: (linha.get(original) or "").strip()
            for original, nova in zip(originais, colunas)
        }
        for linha in leitor
    ]
    return dados, colunas


def limpar_dados(dados, colunas):
    return [
        registro
        for registro in dados
        if all(
            campo in colunas
            and registro.get(campo, "").upper() not in INVALIDOS
            for campo in OBRIGATORIOS
        )
        and any(
            valor and valor.upper() not in INVALIDOS
            for valor in registro.values()
        )
    ]


def salvar_csv_texto(dados, colunas):
    buffer = io.StringIO(newline="")
    escritor = csv.DictWriter(
        buffer,
        fieldnames=colunas,
        delimiter=";",
        extrasaction="ignore",
    )
    escritor.writeheader()
    escritor.writerows(dados)
    return buffer.getvalue()


def limpar_texto(texto):
    dados, colunas = ler_csv_texto(texto)
    limpos = limpar_dados(dados, colunas)
    return salvar_csv_texto(limpos, colunas), len(limpos)


def processar_arquivo(caminho, tipo):
    with open(caminho, "r", newline="", encoding="utf-8-sig") as arquivo:
        conteudo, _ = limpar_texto(arquivo.read())

    nome = os.path.basename(caminho).replace(
        f"_CAPTURA_{tipo}.csv",
        f"_LIMPEZA_{tipo}.csv",
    )
    destino = os.path.join(PASTA_LIMPEZA, nome)
    with open(destino, "w", newline="", encoding="utf-8-sig") as arquivo:
        arquivo.write(conteudo)
    print("Arquivo limpo:", destino)


def processar(bucket, chave, cliente=None):
    if not chave.startswith("bronze/") or not chave.endswith(".csv"):
        raise ValueError(f"chave de bronze invalida: {chave}")

    cliente = cliente or boto3.client("s3", region_name=os.getenv("AWS_REGION"))
    corpo = cliente.get_object(Bucket=bucket, Key=chave)["Body"]
    texto = (
        corpo.read().decode("utf-8-sig")
        if hasattr(corpo, "read")
        else str(corpo)
    )
    conteudo, total = limpar_texto(texto)

    destino = trocar_camada(chave, "silver")
    cliente.put_object(
        Bucket=bucket,
        Key=destino,
        Body=conteudo.encode("utf-8-sig"),
        ContentType="text/csv",
    )
    print(f"bronze -> silver: {chave} ({total} registros)")
    return {"chave": destino, "registros": total}


def lambda_handler(event, context, cliente=None):
    cliente = cliente or boto3.client("s3", region_name=os.getenv("AWS_REGION"))
    processados = []

    for registro in (event or {}).get("Records", []):
        objeto = registro.get("s3", {})
        chave = unquote_plus(objeto.get("object", {}).get("key", ""))
        bucket = objeto.get("bucket", {}).get("name")
        if bucket and chave.startswith("bronze/") and chave.endswith(".csv"):
            processados.append(processar(bucket, chave, cliente=cliente))

    return {"statusCode": 200, "body": {"processados": processados}}


def main():
    arquivos = [
        (arquivo, tipo)
        for tipo in ("HARDWARE", "PROCESSOS")
        for arquivo in glob.glob(
            os.path.join(PASTA_CAPTURA, f"*_CAPTURA_{tipo}.csv")
        )
    ]
    if not arquivos:
        print("Nenhum arquivo de captura encontrado")
        return
    for arquivo, tipo in sorted(arquivos):
        processar_arquivo(arquivo, tipo)


if __name__ == "__main__":
    main()
