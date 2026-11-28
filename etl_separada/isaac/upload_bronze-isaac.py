#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Envia CSVs de captura para a camada Bronze no layout esperado pelo ETL.

Layout de destino:
  bronze/captura/<hardware|processos>/<HOST>/AAAA/MM/DD/<IDENT>_CAPTURA_<TIPO>.csv

Exemplos:
  python upload_bronze.py --arquivos ./*_CAPTURA_HARDWARE.csv ./*_CAPTURA_PROCESSOS.csv
  python upload_bronze.py --dir . --bucket meu-bucket --prefixo bronze/captura/
  python upload_bronze.py --dir . --local-root C:/dados/monitore
"""

import argparse
import csv
import glob
import os
import re
from datetime import datetime
from pathlib import Path

import boto3 


TIPOS = {
    "HARDWARE": "hardware",
    "PROCESSOS": "processos",
}


def _prefixo(v: str) -> str:
    return v if v.endswith("/") else v + "/"


def extrair_metadados(arquivo: Path):
    nome = arquivo.name
    m = re.match(r"^(?P<ident>.+)_CAPTURA_(?P<tipo>HARDWARE|PROCESSOS)\.csv$", nome, re.IGNORECASE)
    if not m:
        raise ValueError(f"Nome fora do padrão CAPTURA: {nome}")
    ident = m.group("ident")
    tipo = m.group("tipo").upper()

    # Data preferencialmente vem do identificador gerado pela captura.py
    dt = None
    for fmt in ("%d-%m-%Y_%H-%M-%S", "%Y-%m-%d_%H-%M-%S"):
        try:
            dt = datetime.strptime(ident, fmt)
            break
        except ValueError:
            pass
    if dt is None:
        dt = datetime.fromtimestamp(arquivo.stat().st_mtime)

    host = inferir_host_csv(arquivo)
    if not host:
        raise ValueError(f"Não foi possível inferir PC_INDUSTRIAL em {nome}")

    return {
        "arquivo": arquivo,
        "ident": ident,
        "tipo": tipo,
        "tipo_dir": TIPOS[tipo],
        "host": host.strip().upper(),
        "dt": dt,
    }


def inferir_host_csv(arquivo: Path):
    with arquivo.open("r", encoding="utf-8-sig", newline="") as f:
        leitor = csv.DictReader(f, delimiter=";")
        for linha in leitor:
            host = (linha.get("PC_INDUSTRIAL") or linha.get("hostname") or "").strip()
            if host:
                return host
    return None


def chave_destino(meta, prefixo_bronze: str):
    d = meta["dt"]
    return (
        f"{_prefixo(prefixo_bronze)}{meta['tipo_dir']}/{meta['host']}/"
        f"{d:%Y/%m/%d}/{meta['ident']}_CAPTURA_{meta['tipo']}.csv"
    )


class S3Storage:
    def __init__(self, bucket: str, region: str):
        import boto3

        self.bucket = bucket
        self.s3 = boto3.client("s3", region_name=region)

    def existe(self, chave: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.s3.head_object(Bucket=self.bucket, Key=chave)
            return True
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            if code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def upload(self, arquivo: Path, chave: str):
        self.s3.upload_file(
            str(arquivo),
            self.bucket,
            chave,
            ExtraArgs={"ContentType": "text/csv; charset=utf-8"},
        )


class LocalStorage:
    def __init__(self, raiz: str):
        self.raiz = Path(raiz)

    def existe(self, chave: str) -> bool:
        return (self.raiz / chave).exists()

    def upload(self, arquivo: Path, chave: str):
        destino = self.raiz / chave
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(arquivo.read_bytes())


def coletar_arquivos(args):
    arquivos = []
    for p in args.arquivos or []:
        arquivos.extend(glob.glob(p))
    if args.dir:
        base = Path(args.dir)
        arquivos.extend(str(p) for p in base.glob("*_CAPTURA_HARDWARE.csv"))
        arquivos.extend(str(p) for p in base.glob("*_CAPTURA_PROCESSOS.csv"))
    # remove duplicados preservando ordem
    vistos = set()
    unicos = []
    for a in arquivos:
        ap = str(Path(a).resolve())
        if ap not in vistos:
            vistos.add(ap)
            unicos.append(Path(ap))
    return unicos


def main():
    ap = argparse.ArgumentParser(description="Upload de CSVs CAPTURA para Bronze (S3 ou local)")
    ap.add_argument("--arquivos", nargs="*", help="Arquivos ou globs CAPTURA_*.csv")
    ap.add_argument("--dir", default="", help="Diretório com arquivos CAPTURA_*.csv")
    ap.add_argument("--bucket", default=os.getenv("S3_BUCKET", ""), help="Bucket S3 de destino")
    ap.add_argument("--region", default=os.getenv("AWS_REGION", "us-east-1"), help="Região AWS")
    ap.add_argument("--prefixo", default=os.getenv("BRONZE_PREFIX", "bronze/captura/"), help="Prefixo bronze")
    ap.add_argument("--local-root", default=os.getenv("ETL_LOCAL_ROOT", ""), help="Usa pasta local em vez de S3")
    ap.add_argument("--sobrescrever", action="store_true", help="Sobrescreve objeto existente")
    ap.add_argument("--dry-run", action="store_true", help="Apenas mostra o que seria enviado")
    args = ap.parse_args()

    arquivos = coletar_arquivos(args)
    if not arquivos:
        raise SystemExit("Nenhum arquivo CAPTURA encontrado. Use --dir ou --arquivos.")

    if args.local_root:
        storage = LocalStorage(args.local_root)
        destino_desc = f"local:{args.local_root}"
    else:
        if not args.bucket:
            raise SystemExit("Defina --bucket ou S3_BUCKET (ou use --local-root para teste local).")
        storage = S3Storage(args.bucket, args.region)
        destino_desc = f"s3://{args.bucket}"

    enviados = 0
    for arquivo in sorted(arquivos):
        meta = extrair_metadados(arquivo)
        chave = chave_destino(meta, args.prefixo)
        if not args.sobrescrever and storage.existe(chave):
            print(f"SKIP {arquivo.name} -> {destino_desc}/{chave} (já existe)")
            continue
        print(f"PUT  {arquivo.name} -> {destino_desc}/{chave}")
        if not args.dry_run:
            storage.upload(arquivo, chave)
            enviados += 1

    if args.dry_run:
        print("Dry-run concluído. Nenhum arquivo foi enviado.")
    else:
        print(f"Concluído: {enviados} arquivo(s) enviado(s).")


if __name__ == "__main__":
    main()
