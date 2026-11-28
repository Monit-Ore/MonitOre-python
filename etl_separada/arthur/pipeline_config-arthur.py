import csv
import io
import json
import os
import re
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo


def fuso_capturas():
    return ZoneInfo(os.getenv("MONITORE_FUSO_CAPTURAS", "America/Sao_Paulo"))


def registrar_tempo():
    return datetime.now(fuso_capturas()).isoformat(timespec="seconds")


def configurar_inteiro(nome, padrao):
    try:
        return int(os.getenv(nome, padrao))
    except ValueError:
        return padrao


def configuracao_s3():
    bucket = os.getenv("MONITORE_BUCKET") or os.getenv("S3_BUCKET")
    if not bucket:
        raise ValueError("Configure MONITORE_BUCKET.")
    return {
        "bucket": bucket,
        **{camada: os.getenv("S3_PREFIX_" + camada.upper(), camada).strip("/")
           for camada in ("bronze", "silver", "gold")},
    }


def configuracao_banco():
    def valor(nome, padrao=None):
        return os.getenv("MYSQL_" + nome) or os.getenv("DB_" + nome, padrao)
    return {
        "host": valor("HOST"), "port": int(valor("PORT", "3306")),
        "user": valor("USER"), "password": valor("PASSWORD"),
        "database": valor("DATABASE", os.getenv("DB_NAME", "monitore")),
    }


def cliente_s3():
    import boto3
    return boto3.client("s3", region_name=os.getenv("S3_REGION") or os.getenv("AWS_REGION"))


def chave_s3(camada, nome):
    return f"{configuracao_s3()[camada]}/{nome}"


def listar_objetos(cliente, bucket, prefixo):
    for pagina in cliente.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefixo):
        for objeto in pagina.get("Contents", []):
            yield objeto["Key"]


@dataclass(frozen=True)
class OrigemArquivo:
    chave: str

    @property
    def nome(self):
        return self.chave.rsplit("/", 1)[-1]

    def ler_bytes(self, cliente):
        corpo = cliente.get_object(Bucket=configuracao_s3()["bucket"], Key=self.chave)["Body"]
        try:
            return corpo.read()
        finally:
            corpo.close()


def escrever_objeto(cliente, bucket, chave, conteudo, content_type):
    cliente.put_object(Bucket=bucket, Key=chave, Body=conteudo, ContentType=content_type)


def json_para_bytes(dados):
    return json.dumps(dados, ensure_ascii=False, indent=2).encode("utf-8")


def ler_csv_texto(texto):
    return list(csv.DictReader(io.StringIO(texto.lstrip("\ufeff")), delimiter=";"))


def csv_para_bytes(registros, colunas):
    buffer = io.StringIO(newline="")
    escritor = csv.DictWriter(buffer, fieldnames=colunas, delimiter=";", extrasaction="ignore")
    escritor.writeheader()
    escritor.writerows(registros)
    return buffer.getvalue().encode("utf-8-sig")


def slug_pc(hostname):
    return re.sub(r"[^A-Z0-9_-]+", "-", str(hostname or "").upper()).strip("-") or "PC"


def parse_data_hora_csv(data, hora):
    return datetime.strptime(f"{data} {hora}", "%d/%m/%Y %H:%M:%S")


_PREFIXO = r"(?P<prefixo_data>\d{2}-\d{2}-\d{4}_\d{2}-\d{2}-\d{2})_(?:(?P<pc>.+)_)?"
_CAPTURA = re.compile(_PREFIXO + r"CAPTURA_(?P<tipo>HARDWARE|PROCESSOS)\.csv")
_LOTE = re.compile(_PREFIXO + r"LOTE_CONCLUIDO\.json")


def parse_nome_captura(nome):
    resultado = _CAPTURA.fullmatch(nome)
    return resultado.groupdict() if resultado else None


def parse_nome_lote(nome):
    resultado = _LOTE.fullmatch(nome)
    return resultado.groupdict() if resultado else None
