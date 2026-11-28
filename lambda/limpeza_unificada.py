"""Lambda S3: limpa os CSVs do Captura unificado de bronze/ para silver/."""

import csv
import io
import logging
import math
from datetime import datetime
from urllib.parse import unquote_plus

LOGGER = logging.getLogger(__name__)
LOGGER.setLevel(logging.INFO)
BASE = ("RODADA", "PC_INDUSTRIAL", "DATA", "HORA")
COLUNAS = {
    "hardware": BASE + (
        "CPU_TOTAL_PCT", "RAM_TOTAL_PCT", "RAM_TOTAL_MB",
        "DISCO_TOTAL_PCT", "QTD_PROCESSOS",
    ),
    "processos": BASE + (
        "PID", "PROCESSO", "PROC_CPU_ABSOLUTA_PCT", "PROC_CPU_GLOBAL_PCT",
        "PROC_RAM_PCT", "PROC_RAM_MB",
    ),
}
LIMITES = {
    "CPU_TOTAL_PCT": 100, "RAM_TOTAL_PCT": 100,
    "DISCO_TOTAL_PCT": 100, "PROC_CPU_GLOBAL_PCT": 100,
    "PROC_RAM_PCT": 100, "RAM_TOTAL_MB": None,
    "QTD_PROCESSOS": None, "PID": None,
    "PROC_CPU_ABSOLUTA_PCT": None, "PROC_RAM_MB": None,
}
INTEIROS = {"PID", "QTD_PROCESSOS", "RODADA"}
AUSENTES = {"", "NA", "N/A", "NONE", "NULL"}


def tipo_da_chave(chave):
    if not chave.startswith("bronze/"):
        return None
    nome = chave.rsplit("/", 1)[-1].lower()
    for tipo in COLUNAS:
        if nome.endswith(f"_{tipo}.csv"):
            return tipo
    return None


def normalizar_numero(texto, campo):
    if texto.upper() in AUSENTES:
        if campo in ("PID", "RODADA", "QTD_PROCESSOS"):
            raise ValueError(f"{campo} ausente")
        return ""
    valor = float(texto.replace(",", "."))
    maximo = LIMITES.get(campo)
    if not math.isfinite(valor) or valor < 0:
        raise ValueError(f"{campo} invalido")
    if maximo is not None and valor > maximo:
        raise ValueError(f"{campo} acima do limite")
    if campo in INTEIROS:
        if not valor.is_integer():
            raise ValueError(f"{campo} deve ser inteiro")
        return str(int(valor))
    return str(valor)


def limpar_texto(texto, tipo):
    """Retorna CSV e contagens; esquema invalido falha sem publicar silver."""
    colunas = COLUNAS[tipo]
    leitor = csv.reader(io.StringIO(texto.lstrip("\ufeff")), delimiter=";", strict=True)
    cabecalho = [campo.strip() for campo in next(leitor, [])]
    if len(set(cabecalho)) != len(cabecalho):
        raise ValueError("CSV com colunas duplicadas")
    faltantes = set(colunas) - set(cabecalho)
    if faltantes:
        raise ValueError(f"Colunas obrigatorias ausentes: {sorted(faltantes)}")

    validos, vistos = [], set()
    contagens = {"entradas": 0, "validas": 0, "invalidas": 0, "duplicadas": 0}
    for valores in leitor:
        if not valores or not any(valor.strip() for valor in valores):
            continue
        contagens["entradas"] += 1
        if len(valores) != len(cabecalho):
            contagens["invalidas"] += 1
            continue
        registro = dict(zip(cabecalho, (valor.strip() for valor in valores)))
        try:
            if any(registro[campo].upper() in AUSENTES for campo in BASE):
                raise ValueError("Identificacao ausente")
            instante = datetime.strptime(
                f"{registro['DATA']} {registro['HORA']}", "%d/%m/%Y %H:%M:%S"
            )
            registro["DATA"] = instante.strftime("%d/%m/%Y")
            registro["HORA"] = instante.strftime("%H:%M:%S")
            registro["RODADA"] = normalizar_numero(registro["RODADA"], "RODADA")
            if tipo == "processos" and registro["PROCESSO"].upper() in AUSENTES:
                raise ValueError("Processo ausente")
            for campo in colunas:
                if campo in LIMITES:
                    registro[campo] = normalizar_numero(registro[campo], campo)
        except ValueError:
            contagens["invalidas"] += 1
            continue
        campos_chave = BASE + (("PID", "PROCESSO") if tipo == "processos" else ())
        chave = tuple(registro[campo] for campo in campos_chave)
        if chave in vistos:
            contagens["duplicadas"] += 1
            continue
        vistos.add(chave)
        validos.append((instante, registro))

    validos.sort(key=lambda item: (
        item[0], item[1]["PC_INDUSTRIAL"], int(item[1]["RODADA"]),
        int(item[1].get("PID", 0)), item[1].get("PROCESSO", ""),
    ))
    saida = io.StringIO(newline="")
    escritor = csv.DictWriter(saida, fieldnames=colunas, delimiter=";", extrasaction="ignore")
    escritor.writeheader()
    escritor.writerows(registro for _, registro in validos)
    contagens["validas"] = len(validos)
    return saida.getvalue(), contagens


def processar(bucket, chave, cliente, versao=None):
    tipo = tipo_da_chave(chave)
    if tipo is None:
        raise ValueError(f"Arquivo de captura bronze invalido: {chave}")
    parametros = {"Bucket": bucket, "Key": chave}
    if versao:
        parametros["VersionId"] = versao
    corpo = cliente.get_object(**parametros)["Body"]
    try:
        texto = corpo.read().decode("utf-8-sig")
    finally:
        corpo.close()
    conteudo, contagens = limpar_texto(texto, tipo)
    destino = "silver/" + chave.split("/", 1)[1]
    cliente.put_object(
        Bucket=bucket, Key=destino, Body=conteudo.encode("utf-8-sig"),
        ContentType="text/csv; charset=utf-8",
    )
    resultado = {"bucket": bucket, "origem": chave, "chave": destino, **contagens}
    LOGGER.info("Limpeza concluida: %s", resultado)
    return resultado


def lambda_handler(event, context, cliente=None):
    """Recebe ObjectCreated do S3; erros propagam para permitir nova tentativa."""
    processados, ignorados = [], 0
    for registro in (event or {}).get("Records", []):
        if (registro.get("eventSource") != "aws:s3"
                or not registro.get("eventName", "").startswith("ObjectCreated:")):
            ignorados += 1
            continue
        objeto = registro["s3"]["object"]
        chave = unquote_plus(objeto["key"])
        if tipo_da_chave(chave) is None:
            ignorados += 1
            continue
        if cliente is None:
            import boto3
            cliente = boto3.client("s3")
        processados.append(processar(
            registro["s3"]["bucket"]["name"], chave, cliente, objeto.get("versionId")
        ))
    return {"statusCode": 200, "processados": processados, "ignorados": ignorados}
