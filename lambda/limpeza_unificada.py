"""Limpeza da captura unificada para o tratamento unificado, local ou Lambda.

Com --bucket ou na Lambda, le bronze/ e grava em prata/ no mesmo bucket.
Preserva os cabecalhos e o historico de hardware/processos que alimentam
Jeff, Amanda, Duda e Arthur. A limpeza valida medidas; os limites de alerta,
classificacoes e previsoes sao responsabilidade do tratamento.
"""

import argparse
import csv
import io
import json
import logging
import math
from datetime import datetime
from pathlib import Path
import tempfile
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


def tipo_do_arquivo(nome):
    nome = str(nome).rsplit("/", 1)[-1].lower()
    for tipo in COLUNAS:
        if nome.endswith(f"_{tipo}.csv"):
            return tipo
    return None


def tipo_da_chave(chave):
    return tipo_do_arquivo(chave) if chave.startswith("bronze/") else None


def normalizar_numero(texto, campo):
    if texto.upper() in AUSENTES:
        if campo in ("PID", "RODADA"):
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
    if any(not campo for campo in cabecalho):
        raise ValueError("CSV com coluna sem nome")
    # O tratamento compartilha o historico completo entre Amanda e Arthur.
    # Campos adicionais da captura nao podem desaparecer na Silver.
    colunas_saida = list(colunas) + [campo for campo in cabecalho if campo not in colunas]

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
    escritor = csv.DictWriter(saida, fieldnames=colunas_saida, delimiter=";")
    escritor.writeheader()
    escritor.writerows(registro for _, registro in validos)
    contagens["validas"] = len(validos)
    return saida.getvalue(), contagens


def processar_arquivo(origem, destino):
    """Limpa arquivo local sem alterar o original; publica por substituicao atomica."""
    origem, destino = Path(origem).resolve(), Path(destino).resolve()
    if origem == destino:
        raise ValueError("A Silver deve ter caminho diferente da captura original")
    tipo = tipo_do_arquivo(origem.name)
    if tipo is None:
        raise ValueError(f"Arquivo de captura invalido: {origem.name}")
    conteudo, contagens = limpar_texto(origem.read_text(encoding="utf-8-sig"), tipo)
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporario = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8-sig", newline="", dir=destino.parent,
            prefix="limpeza_", suffix=".tmp", delete=False,
        ) as arquivo:
            temporario = Path(arquivo.name)
            arquivo.write(conteudo)
        temporario.replace(destino)
    finally:
        if temporario is not None and temporario.exists():
            temporario.unlink()
    return {"origem": str(origem), "chave": str(destino), **contagens}


def processar_pasta(entrada, saida):
    """Gera a Silver local aceitando nomes CAPTURA e chaves particionadas."""
    entrada, saida = Path(entrada).resolve(), Path(saida).resolve()
    if not entrada.is_dir():
        raise FileNotFoundError(f"Pasta de captura nao encontrada: {entrada}")
    if entrada == saida or saida in entrada.parents:
        raise ValueError("A pasta de saida deve ser diferente e nao conter a entrada")
    arquivos = sorted(
        caminho for caminho in entrada.rglob("*")
        if caminho.is_file() and tipo_do_arquivo(caminho.name)
        and saida not in caminho.parents
    )
    if not arquivos:
        raise FileNotFoundError(f"Nenhum CSV de hardware/processos em {entrada}")
    resultados = []
    for origem in arquivos:
        relativo = origem.relative_to(entrada)
        nome = relativo.name.replace("_CAPTURA_", "_LIMPEZA_")
        resultados.append(processar_arquivo(origem, saida / relativo.parent / nome))
    return resultados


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
    destino = "prata/" + chave.split("/", 1)[1]
    cliente.put_object(
        Bucket=bucket, Key=destino, Body=conteudo.encode("utf-8-sig"),
        ContentType="text/csv; charset=utf-8",
    )
    resultado = {"bucket": bucket, "origem": chave, "chave": destino, **contagens}
    LOGGER.info("Limpeza concluida: %s", resultado)
    return resultado


def processar_bucket(bucket, cliente, prefixo="bronze/", reprocessar=False):
    """Executa no computador: lista a Bronze e publica a limpeza na Prata.

    Processa um CSV por vez, sem apagar a origem. Por padrao, a presenca
    da mesma chave na Prata basta para pular o arquivo; --reprocessar
    deve ser usado se a origem mudou ou se as regras de limpeza mudaram.
    """
    if not prefixo.startswith("bronze/"):
        raise ValueError("O prefixo de entrada deve comecar com bronze/")
    paginador = cliente.get_paginator("list_objects_v2")
    existentes = set()
    if not reprocessar:
        prefixo_prata = "prata/" + prefixo.split("/", 1)[1]
        for pagina in paginador.paginate(Bucket=bucket, Prefix=prefixo_prata):
            existentes.update(objeto["Key"] for objeto in pagina.get("Contents", []))

    resumo = {"bucket": bucket, "prefixo": prefixo, "encontrados": 0,
              "processados": 0, "ja_existentes": 0, "ignorados": 0,
              "entradas": 0, "validas": 0, "invalidas": 0,
              "duplicadas": 0, "falhas": []}
    for pagina in paginador.paginate(Bucket=bucket, Prefix=prefixo):
        for objeto in pagina.get("Contents", []):
            chave = objeto["Key"]
            if tipo_da_chave(chave) is None:
                resumo["ignorados"] += 1
                continue
            resumo["encontrados"] += 1
            destino = "prata/" + chave.split("/", 1)[1]
            if destino in existentes:
                resumo["ja_existentes"] += 1
                LOGGER.info("Ja existe na Prata: %s", destino)
                continue
            try:
                resultado = processar(bucket, chave, cliente)
            except Exception as erro:
                resumo["falhas"].append({"origem": chave, "erro": str(erro)})
                LOGGER.error("Falha em %s: %s", chave, erro)
                continue
            resumo["processados"] += 1
            for campo in ("entradas", "validas", "invalidas", "duplicadas"):
                resumo[campo] += resultado[campo]
    return resumo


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


def main(argv=None):
    parser = argparse.ArgumentParser(description="Limpeza unificada: captura -> Silver")
    parser.add_argument("--bucket", help="Executa localmente: le bronze/ e grava prata/ neste bucket S3")
    parser.add_argument("--prefixo", default="bronze/", help="Prefixo Bronze a processar; padrao bronze/")
    parser.add_argument("--reprocessar", action="store_true", help="Regrava tambem os CSVs ja presentes na Prata")
    parser.add_argument("--perfil", help="Perfil AWS local; padrao: credenciais padrao do boto3")
    parser.add_argument("--regiao", help="Regiao AWS; padrao: configuracao local")
    parser.add_argument("--entrada", help="Pasta dos CSVs de captura/Bronze (modo somente arquivos locais)")
    parser.add_argument("--saida", help="Pasta Silver para o tratamento unificado (modo somente arquivos locais)")
    args = parser.parse_args(argv)
    if args.bucket:
        if args.entrada or args.saida:
            parser.error("Use --bucket ou --entrada e --saida, sem misturar os modos")
        if not args.prefixo.startswith("bronze/"):
            parser.error("--prefixo deve comecar com bronze/")
        import boto3
        logging.basicConfig(level=logging.INFO, format="%(message)s")
        sessao = boto3.Session(profile_name=args.perfil, region_name=args.regiao)
        resumo = processar_bucket(args.bucket, sessao.client("s3"), args.prefixo, args.reprocessar)
        print(json.dumps(resumo, ensure_ascii=False, indent=2))
        return 1 if resumo["falhas"] else 0
    if not args.entrada or not args.saida:
        parser.error("Informe --bucket NOME ou --entrada PASTA --saida PASTA")
    if args.perfil or args.regiao or args.reprocessar or args.prefixo != "bronze/":
        parser.error("--perfil, --regiao, --prefixo e --reprocessar exigem --bucket")
    print(json.dumps(processar_pasta(args.entrada, args.saida), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
