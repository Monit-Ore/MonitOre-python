#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MonitOre - Worker de ETL (roda na EC2)

    S3 bronze/  (CSV bruto enviado pelas torres)
        └─ limpeza.py + tratamento.py (os scripts do projeto, sem alteração de lógica)
            └─ S3 prata/  (CSV tratado: HISTORICO_*, RESUMO_*, STATUS_PCS, ALERTAS...)
                └─ S3 ouro/<HOSTNAME>/ultimas-24h.json  (contrato lido pela dashboard)

Um ciclo (uma execução) faz:
  1. lista os CSVs novos em bronze/captura/ e pareia hardware + processos (mesmo host e identificador);
  2. junta tudo num único par CAPTURA_* com identificador do ciclo (o LeitorSilver.java lê o arquivo
     HISTORICO_HARDWARE mais recente, então um arquivo por ciclo com todos os PCs funciona para ele);
  3. roda limpeza.py e tratamento.py numa pasta temporária;
  4. grava os CSVs tratados em prata/;
  5. atualiza o JSON de cada torre em ouro/ (merge com o anterior, deduplica, corta 24 h,
     renumera as rodadas e converte as datas para UTC);
  6. move os arquivos processados de bronze/captura/ para bronze/processado/.

É idempotente: se algo falhar antes do passo 6, os arquivos continuam no bronze e o próximo ciclo
reprocessa (o merge deduplica por data/hora).

Uso:
    python3 etl_pipeline.py                  # 1 ciclo (use com systemd timer ou cron)
    python3 etl_pipeline.py --loop 60        # roda a cada 60 s (alternativa ao timer)
    python3 etl_pipeline.py --local-root X   # usa uma pasta local no lugar do S3 (testes)
"""

import argparse
import csv
import io
import json
import logging
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    import fcntl  # trava de execução (Linux)
except ImportError:  # pragma: no cover
    fcntl = None

log = logging.getLogger("etl")

# ----------------------------------------------------------------------------
# Configuração (tudo por variável de ambiente; nada de segredo no código)
# ----------------------------------------------------------------------------
def carregar_config(args):
    env = os.environ.get
    prefixo = lambda v: v if v.endswith("/") else v + "/"
    cfg = {
        "storage": "local" if args.local_root else env("ETL_STORAGE", "s3"),
        "local_root": args.local_root or env("ETL_LOCAL_ROOT", ""),
        "bucket": env("S3_BUCKET", ""),
        "regiao": env("AWS_REGION", "us-east-1"),
        "bronze": prefixo(env("BRONZE_PREFIX", "bronze/captura/")),
        "processado": prefixo(env("PROCESSADO_PREFIX", "bronze/processado/")),
        "rejeitado": prefixo(env("REJEITADO_PREFIX", "bronze/rejeitado/")),
        "prata": prefixo(env("PRATA_PREFIX", "prata/")),
        "ouro": prefixo(env("OURO_PREFIX", "ouro/")),
        "fuso": env("FUSO_CAPTURA", "America/Sao_Paulo"),
        "horas_ouro": float(env("HORAS_OURO", "24")),
        "horas_processos": float(env("HORAS_PROCESSOS_OURO", "6")),
        "passo_processos_min": float(env("PASSO_PROCESSOS_MIN", "5")),
        "max_objetos": int(env("MAX_OBJETOS_CICLO", "400")),
        "orfao_max_min": float(env("ORFAO_MAX_MINUTOS", "30")),
        "scripts_dir": Path(env("ETL_SCRIPTS_DIR", str(Path(__file__).resolve().parent))),
        "lock": env("ETL_LOCK", "/tmp/monitore-etl.lock"),
    }
    if cfg["storage"] == "s3" and not cfg["bucket"]:
        raise SystemExit("Defina S3_BUCKET (ex.: bucket-monitore-isaac).")
    if cfg["storage"] == "local" and not cfg["local_root"]:
        raise SystemExit("Defina --local-root ou ETL_LOCAL_ROOT para o modo local.")
    return cfg


# ----------------------------------------------------------------------------
# Armazenamento: S3 (produção) ou pasta local (testes) com a mesma interface
# ----------------------------------------------------------------------------
class S3Storage:
    def __init__(self, bucket, regiao):
        import boto3  # importado aqui para o modo local não exigir boto3
        from botocore.exceptions import ClientError
        self._erro = ClientError
        self.bucket = bucket
        self.s3 = boto3.client("s3", region_name=regiao)  # credenciais: IAM Role da EC2

    def listar(self, prefixo, limite):
        itens = []
        pag = self.s3.get_paginator("list_objects_v2")
        for pagina in pag.paginate(Bucket=self.bucket, Prefix=prefixo):
            for o in pagina.get("Contents", []):
                if o["Key"].endswith("/"):
                    continue
                itens.append((o["Key"], o["Size"], o["LastModified"]))
                if len(itens) >= limite:
                    return sorted(itens)
        return sorted(itens)

    def ler(self, chave):
        try:
            return self.s3.get_object(Bucket=self.bucket, Key=chave)["Body"].read()
        except self._erro as e:
            if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
                return None
            raise

    def gravar(self, chave, dados, content_type):
        self.s3.put_object(Bucket=self.bucket, Key=chave, Body=dados,
                           ContentType=content_type, CacheControl="no-cache")

    def mover(self, origem, destino):
        self.s3.copy_object(Bucket=self.bucket, Key=destino,
                            CopySource={"Bucket": self.bucket, "Key": origem})
        self.s3.delete_object(Bucket=self.bucket, Key=origem)


class LocalStorage:
    def __init__(self, raiz):
        self.raiz = Path(raiz)
        self.raiz.mkdir(parents=True, exist_ok=True)

    def listar(self, prefixo, limite):
        itens = []
        base = self.raiz / prefixo
        if base.exists():
            for p in base.rglob("*"):
                if p.is_file():
                    chave = p.relative_to(self.raiz).as_posix()
                    itens.append((chave, p.stat().st_size,
                                  datetime.fromtimestamp(p.stat().st_mtime, tz=timezone.utc)))
        return sorted(itens)[:limite]

    def ler(self, chave):
        p = self.raiz / chave
        return p.read_bytes() if p.exists() else None

    def gravar(self, chave, dados, content_type):
        p = self.raiz / chave
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_bytes(dados)
        os.replace(tmp, p)

    def mover(self, origem, destino):
        d = self.raiz / destino
        d.parent.mkdir(parents=True, exist_ok=True)
        os.replace(self.raiz / origem, d)


# ----------------------------------------------------------------------------
# Leitura/escrita de CSV (formato do projeto: ';' e utf-8-sig)
# ----------------------------------------------------------------------------
OBRIGATORIAS_HW = ["RODADA", "PC_INDUSTRIAL", "DATA", "HORA", "CPU_TOTAL_PCT",
                   "RAM_TOTAL_PCT", "RAM_TOTAL_MB", "DISCO_TOTAL_PCT", "QTD_PROCESSOS"]
OBRIGATORIAS_PR = ["RODADA", "PC_INDUSTRIAL", "DATA", "HORA", "PID", "PROCESSO",
                   "PROC_CPU_ABSOLUTA_PCT", "PROC_CPU_GLOBAL_PCT", "PROC_RAM_PCT", "PROC_RAM_MB"]


def ler_csv_bytes(dados):
    texto = dados.decode("utf-8-sig")
    leitor = csv.DictReader(io.StringIO(texto, newline=""), delimiter=";")
    linhas = [{(k or "").strip(): (v or "").strip() for k, v in l.items()} for l in leitor]
    return list(leitor.fieldnames or []), linhas


def escrever_csv(caminho, colunas, linhas):
    with open(caminho, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=colunas, delimiter=";", extrasaction="ignore")
        w.writeheader()
        w.writerows(linhas)


def num(valor, padrao=None):
    if valor is None or str(valor).strip() == "":
        return padrao
    try:
        return float(str(valor).strip().replace(",", "."))
    except ValueError:
        return padrao


# ----------------------------------------------------------------------------
# Passo 1: descobrir e parear os arquivos do bronze
# ----------------------------------------------------------------------------
def classificar_bronze(itens, cfg):
    """bronze/captura/<hardware|processos>/<HOST>/AAAA/MM/DD/<ident>_CAPTURA_<TIPO>.csv"""
    hw, pr, invalidos = {}, {}, []
    for chave, tamanho, modificado in itens:
        resto = chave[len(cfg["bronze"]):].split("/")
        nome = resto[-1]
        if len(resto) < 3 or resto[0] not in ("hardware", "processos"):
            invalidos.append(chave)
            continue
        tipo, host = resto[0], resto[1]
        sufixo = "_CAPTURA_HARDWARE.csv" if tipo == "hardware" else "_CAPTURA_PROCESSOS.csv"
        if not nome.endswith(sufixo) or tamanho == 0:
            invalidos.append(chave)
            continue
        ident = nome[: -len(sufixo)]
        destino = hw if tipo == "hardware" else pr
        destino[(host, ident)] = (chave, modificado)
    return hw, pr, invalidos


def mesclar_chunks(storage, chaves, obrigatorias, cfg):
    """Junta vários CSVs do mesmo tipo (união de colunas). Chunk inválido vai para 'rejeitado'."""
    colunas, linhas, usados, rejeitados = [], [], [], []
    for chave in chaves:
        try:
            cab, rows = ler_csv_bytes(storage.ler(chave))
            faltando = [c for c in obrigatorias if c not in cab]
            if faltando:
                raise ValueError("colunas ausentes: " + ", ".join(faltando))
        except Exception as e:  # noqa: BLE001
            log.warning("chunk rejeitado %s (%s)", chave, e)
            rejeitados.append(chave)
            continue
        for c in cab:
            if c not in colunas:
                colunas.append(c)
        linhas.extend(rows)
        usados.append(chave)
    return colunas, linhas, usados, rejeitados


# ----------------------------------------------------------------------------
# Passos 3-4: limpeza + tratamento (scripts do projeto)
# ----------------------------------------------------------------------------
def rodar_script(nome, pasta, cfg):
    script = cfg["scripts_dir"] / nome
    if not script.exists():
        raise FileNotFoundError(f"{script} não encontrado (copie limpeza.py e tratamento.py para {cfg['scripts_dir']})")
    r = subprocess.run([sys.executable, str(script)], cwd=pasta, env=os.environ.copy(),
                       capture_output=True, text=True, timeout=900)
    if r.returncode != 0:
        raise RuntimeError(f"{nome} falhou (código {r.returncode}):\n{r.stdout[-1500:]}\n{r.stderr[-1500:]}")
    return r.stdout


# ----------------------------------------------------------------------------
# Passo 5: Ouro (JSON por torre)
# ----------------------------------------------------------------------------
def para_iso_utc(data_br, hora, fuso):
    """'31/10/2026' + '17:44:19' no fuso da torre -> '2026-10-31T20:44:19.000Z'"""
    try:
        d = datetime.strptime(f"{data_br} {hora}", "%d/%m/%Y %H:%M:%S").replace(tzinfo=ZoneInfo(fuso))
    except ValueError:
        return None
    return d.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def pct_ok(v):
    return v is not None and 0 <= v <= 100


def _metric_pct(v):
    """Aceita percentual válido; retorna None para componente não configurado/ausente."""
    return v if pct_ok(v) else None


def hw_para_contrato(linha, fuso):
    host = (linha.get("PC_INDUSTRIAL") or "").strip()
    t = para_iso_utc(linha.get("DATA", ""), linha.get("HORA", ""), fuso)
    cpu = _metric_pct(num(linha.get("CPU_TOTAL_PCT")))
    ram = _metric_pct(num(linha.get("RAM_TOTAL_PCT")))
    dsk = _metric_pct(num(linha.get("DISCO_TOTAL_PCT")))
    ram_mb = num(linha.get("RAM_TOTAL_MB"))
    qtd = num(linha.get("QTD_PROCESSOS"))
    if not host or not t:
        return None
    # mantém o registro se houver ao menos uma métrica configurada
    if cpu is None and ram is None and dsk is None:
        return None
    reg = {
        "hostname": host,
        "dataHora": t,
        "cpuTotalPct": cpu,
        "ramTotalPct": ram,
        "discoTotalPct": dsk,
        "qtdProcessos": int(qtd) if qtd is not None else 0,
    }
    if ram_mb is not None and ram_mb >= 0:
        reg["ramTotalMb"] = ram_mb
    return reg


def pr_para_contrato(linha, fuso):
    host = (linha.get("PC_INDUSTRIAL") or "").strip()
    t = para_iso_utc(linha.get("DATA", ""), linha.get("HORA", ""), fuso)
    pid = num(linha.get("PID"))
    nome = (linha.get("PROCESSO") or "").strip()
    cpu_g = _metric_pct(num(linha.get("PROC_CPU_GLOBAL_PCT")))
    cpu_a = num(linha.get("PROC_CPU_ABSOLUTA_PCT"))
    ram_pct = _metric_pct(num(linha.get("PROC_RAM_PCT")))
    ram_mb = num(linha.get("PROC_RAM_MB"))
    if not host or not t or pid is None or not nome:
        return None
    # Windows: "System Idle Process" (PID 0) é o INVERSO do uso de CPU (~85% ocioso); não é consumo
    if int(pid) == 0 or nome.lower() == "system idle process":
        return None
    # mantém o registro se houver ao menos uma métrica de processo
    if cpu_g is None and ram_pct is None and ram_mb is None and cpu_a is None:
        return None
    reg = {
        "hostname": host,
        "dataHora": t,
        "pid": int(pid),
        "processo": nome,
        "procCpuGlobalPct": cpu_g,
        "procRamPct": ram_pct,
        "procRamMb": ram_mb if ram_mb is not None and ram_mb >= 0 else 0.0,
    }
    if cpu_a is not None and cpu_a >= 0:
        reg["procCpuAbsolutaPct"] = cpu_a
    io = num(linha.get("PROC_DISCO_IO_MBS"))
    if io is not None and io >= 0:
        reg["procDiscoIoMbs"] = io
    return reg


def decimar_processos(registros, passo_min):
    """Mantém a rodada mais recente e, para trás, uma rodada a cada ~passo_min minutos."""
    if not registros or passo_min <= 0:
        return registros
    instantes = sorted({r["dataHora"] for r in registros}, reverse=True)
    mantidos, ultimo = set(), None
    for t in instantes:
        dt = parse_iso(t)
        if ultimo is None or (ultimo - dt).total_seconds() >= passo_min * 60 - 5:
            mantidos.add(t)
            ultimo = dt
    return [r for r in registros if r["dataHora"] in mantidos]


def mediana_intervalo(hw):
    ts = [parse_iso(r["dataHora"]) for r in hw[-300:]]
    deltas = [(b - a).total_seconds() for a, b in zip(ts, ts[1:]) if 0 < (b - a).total_seconds() < 3600]
    return int(round(statistics.median(deltas))) if deltas else 10


def montar_ouro(host, hw_novos, pr_novos, existente, cfg):
    hw, pr = {}, {}
    if existente:
        for r in existente.get("hardware", []):
            hw[r["dataHora"]] = r
        for r in existente.get("processos", []):
            pr[(r["dataHora"], r["pid"])] = r
    for r in hw_novos:
        hw[r["dataHora"]] = r
    for r in pr_novos:
        pr[(r["dataHora"], r["pid"])] = r

    hw_l = sorted(hw.values(), key=lambda r: r["dataHora"])
    if not hw_l:
        return None
    fim = parse_iso(hw_l[-1]["dataHora"])
    corte_hw = (fim - timedelta(hours=cfg["horas_ouro"])).isoformat().replace("+00:00", "Z")
    corte_pr = (fim - timedelta(hours=cfg["horas_processos"])).isoformat().replace("+00:00", "Z")
    hw_l = [r for r in hw_l if parse_iso(r["dataHora"]) >= parse_iso(corte_hw)]
    pr_l = [r for r in pr.values() if parse_iso(r["dataHora"]) >= parse_iso(corte_pr)]
    pr_l = decimar_processos(pr_l, cfg["passo_processos_min"])
    pr_l.sort(key=lambda r: (r["dataHora"], r["pid"]))

    # "rodada" do captura.py reinicia a cada execução: renumeramos de forma contínua por instante
    rodada_de = {t: i + 1 for i, t in enumerate(sorted({r["dataHora"] for r in hw_l} | {r["dataHora"] for r in pr_l}))}
    for r in hw_l + pr_l:
        r["rodada"] = rodada_de[r["dataHora"]]
        r["hostname"] = host
    hw_l = [{"rodada": r["rodada"], **{k: v for k, v in r.items() if k != "rodada"}} for r in hw_l]
    pr_l = [{"rodada": r["rodada"], **{k: v for k, v in r.items() if k != "rodada"}} for r in pr_l]

    return {
        "schemaVersion": 1,
        "origem": "EC2-ETL",
        "geradoEm": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "hostname": host,
        "intervaloSegundos": mediana_intervalo(hw_l),
        "hardware": hw_l,
        "processos": pr_l,
    }


def _agrupar_maiusculo(por_host):
    saida = {}
    for host, regs in por_host.items():
        saida.setdefault(host.strip().upper(), []).extend(regs)
    return saida


def atualizar_ouro(storage, pasta, id_ciclo, cfg):
    cab_h, hist_hw = ler_csv_bytes((pasta / f"{id_ciclo}_HISTORICO_HARDWARE.csv").read_bytes())
    arq_pr = pasta / f"{id_ciclo}_HISTORICO_PROCESSOS.csv"
    hist_pr = ler_csv_bytes(arq_pr.read_bytes())[1] if arq_pr.exists() else []

    por_host_hw, por_host_pr = {}, {}
    for l in hist_hw:
        r = hw_para_contrato(l, cfg["fuso"])
        if r:
            por_host_hw.setdefault(r["hostname"], []).append(r)
    for l in hist_pr:
        r = pr_para_contrato(l, cfg["fuso"])
        if r:
            por_host_pr.setdefault(r["hostname"], []).append(r)

    gravados = []
    # O model do Node monta a chave com o hostname em MAIÚSCULAS (S3 diferencia maiúsculas de minúsculas)
    por_host_hw = _agrupar_maiusculo(por_host_hw)
    por_host_pr = _agrupar_maiusculo(por_host_pr)
    for host in sorted(por_host_hw):
        chave = f"{cfg['ouro']}{host}/ultimas-24h.json"
        bruto = storage.ler(chave)
        try:
            existente = json.loads(bruto) if bruto else None
        except json.JSONDecodeError:
            log.warning("ouro corrompido em %s; será recriado", chave)
            existente = None
        obj = montar_ouro(host, por_host_hw[host], por_host_pr.get(host, []), existente, cfg)
        if obj:
            corpo = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            storage.gravar(chave, corpo, "application/json")
            gravados.append((host, len(obj["hardware"]), len(obj["processos"]), len(corpo)))
    return gravados


# ----------------------------------------------------------------------------
# Um ciclo completo
# ----------------------------------------------------------------------------
def executar_ciclo(storage, cfg):
    agora = datetime.now(timezone.utc)
    itens = storage.listar(cfg["bronze"], cfg["max_objetos"])
    if not itens:
        log.info("nada novo em %s", cfg["bronze"])
        return 0

    hw, pr, invalidos = classificar_bronze(itens, cfg)
    for chave in invalidos:  # fora do padrão: tira do caminho para não travar o ciclo
        log.warning("arquivo fora do padrão: %s -> rejeitado", chave)
        storage.mover(chave, cfg["rejeitado"] + chave[len(cfg["bronze"]):])

    # pareamento: cada hardware leva o processos com mesmo (host, identificador)
    pares = [(k, hw[k][0], pr.get(k, (None,))[0]) for k in sorted(hw)]
    orfaos = [(k, v) for k, v in pr.items() if k not in hw]
    for k, (chave, modificado) in orfaos:  # processos sem hardware: espera; se velho, rejeita
        idade_min = (agora - modificado).total_seconds() / 60
        if idade_min > cfg["orfao_max_min"]:
            log.warning("processos órfão há %.0f min: %s -> rejeitado", idade_min, chave)
            storage.mover(chave, cfg["rejeitado"] + chave[len(cfg["bronze"]):])

    if not pares:
        log.info("nenhum hardware novo (processos órfãos aguardam o hardware correspondente)")
        return 0

    pasta = Path(tempfile.mkdtemp(prefix="etl_"))
    try:
        id_ciclo = datetime.now(ZoneInfo(cfg["fuso"])).strftime("%d-%m-%Y_%H-%M-%S")

        col_h, linhas_h, usados_h, rej_h = mesclar_chunks(storage, [p[1] for p in pares], OBRIGATORIAS_HW, cfg)
        chaves_pr = [p[2] for p in pares if p[2]]
        col_p, linhas_p, usados_p, rej_p = mesclar_chunks(storage, chaves_pr, OBRIGATORIAS_PR, cfg)
        for chave in rej_h + rej_p:
            storage.mover(chave, cfg["rejeitado"] + chave[len(cfg["bronze"]):])
        if not linhas_h:
            log.warning("ciclo sem linhas de hardware válidas")
            return 0

        escrever_csv(pasta / f"{id_ciclo}_CAPTURA_HARDWARE.csv", col_h, linhas_h)
        if linhas_p:
            escrever_csv(pasta / f"{id_ciclo}_CAPTURA_PROCESSOS.csv", col_p, linhas_p)
        log.info("ciclo %s: %d chunks hardware (%d linhas), %d chunks processos (%d linhas)",
                 id_ciclo, len(usados_h), len(linhas_h), len(usados_p), len(linhas_p))

        rodar_script("limpeza.py", pasta, cfg)
        saida = rodar_script("tratamento-isaac.py", pasta, cfg)
        for l in saida.splitlines():
            if "nao encontrado" in l or "não encontrado" in l:
                log.warning("tratamento: %s", l.strip())

        if not (pasta / f"{id_ciclo}_HISTORICO_HARDWARE.csv").exists():
            raise RuntimeError("tratamento não gerou HISTORICO_HARDWARE (hostnames cadastrados em PC_Industrial?)")

        # Prata: todos os CSVs tratados, na pasta prata/ (nome original; o Java lê pelo sufixo)
        for arq in sorted(pasta.glob(f"{id_ciclo}_*.csv")):
            if "_CAPTURA_" in arq.name or "_LIMPEZA_" in arq.name:
                continue
            storage.gravar(cfg["prata"] + arq.name, arq.read_bytes(), "text/csv")

        gravados = atualizar_ouro(storage, pasta, id_ciclo, cfg)
        for host, nh, np_, tam in gravados:
            log.info("ouro/%s/ultimas-24h.json: %d hardware, %d processos, %.1f KB", host, nh, np_, tam / 1024)
        if not gravados:
            raise RuntimeError("nenhum JSON do ouro foi gravado")

        # só agora tira do bronze (passo final = idempotência)
        for chave in usados_h + usados_p:
            storage.mover(chave, cfg["processado"] + chave[len(cfg["bronze"]):])
        return len(usados_h) + len(usados_p)
    finally:
        shutil.rmtree(pasta, ignore_errors=True)


def com_trava(cfg, fn):
    if fcntl is None:
        return fn()
    with open(cfg["lock"], "w") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            log.info("outro ciclo ainda está rodando; saindo")
            return 0
        return fn()


def main():
    ap = argparse.ArgumentParser(description="MonitOre - ETL Bronze -> Prata -> Ouro")
    ap.add_argument("--loop", type=int, default=0, help="repete a cada N segundos (0 = um ciclo)")
    ap.add_argument("--local-root", default="", help="usa pasta local no lugar do S3 (testes)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = carregar_config(args)
    storage = LocalStorage(cfg["local_root"]) if cfg["storage"] == "local" else S3Storage(cfg["bucket"], cfg["regiao"])

    while True:
        try:
            com_trava(cfg, lambda: executar_ciclo(storage, cfg))
        except Exception:  # noqa: BLE001
            log.exception("ciclo falhou (arquivos continuam no bronze e serão reprocessados)")
            if not args.loop:
                sys.exit(1)
        if not args.loop:
            break
        time.sleep(args.loop)


if __name__ == "__main__":
    main()
