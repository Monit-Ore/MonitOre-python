"""Captura real de hardware/processos e envio para bronze/ do bucket único."""

import argparse
import csv
import os
import socket
import time
import unicodedata
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
import mysql.connector
import psutil

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def carregar_env():
    """Carrega .env.dev/.env da raiz do projeto (uso local)."""
    for nome in (".env.dev", ".env"):
        caminho = os.path.normpath(os.path.join(BASE_DIR, "..", nome))
        if not os.path.exists(caminho):
            continue
        with open(caminho, "r", encoding="utf-8") as arquivo:
            for linha in arquivo:
                texto = linha.strip()
                if not texto or texto.startswith("#") or "=" not in texto:
                    continue
                chave, valor = texto.split("=", 1)
                os.environ.setdefault(
                    chave.strip(),
                    valor.strip().strip('"').strip("'"),
                )


def criar_cliente_s3():
    parametros = {"region_name": os.getenv("AWS_REGION")}
    chave = os.getenv("AWS_ACCESS_KEY_ID")
    segredo = os.getenv("AWS_SECRET_ACCESS_KEY")
    token = os.getenv("AWS_SESSION_TOKEN")
    if chave and segredo:
        parametros["aws_access_key_id"] = chave
        parametros["aws_secret_access_key"] = segredo
        if token:
            parametros["aws_session_token"] = token
    return boto3.client("s3", **parametros)


def objeto_existe(cliente, bucket, chave):
    try:
        cliente.head_object(Bucket=bucket, Key=chave)
        return True
    except ClientError as erro:
        codigo = erro.response.get("Error", {}).get("Code")
        if codigo in ("404", "NotFound", "NoSuchKey"):
            return False
        raise


carregar_env()

TOTAL_REGISTROS_LIMITE = 50
INTERVALO_SEGUNDOS = 10
CAMADAS = ("bronze", "silver", "gold")


def chave_objeto(camada, hostname, instante=None, tipo=None, extensao="csv"):
    """Monta {camada}/{hostname}/AAAA/MM/DD/{hostname}_AAAAMMDD-HHMMSS[_tipo].ext."""
    camada = str(camada or "").strip().lower()
    if camada not in CAMADAS:
        raise ValueError(f"camada invalida: {camada}")

    hostname = str(hostname or "").strip()
    if not hostname or "/" in hostname or "\\" in hostname:
        raise ValueError("hostname invalido")

    if instante is None:
        instante = datetime.now(timezone.utc)
    elif isinstance(instante, datetime):
        instante = instante.replace(tzinfo=timezone.utc) if instante.tzinfo is None else instante
        instante = instante.astimezone(timezone.utc)
    else:
        texto = str(instante).strip().replace("Z", "+00:00")
        instante = datetime.fromisoformat(texto).astimezone(timezone.utc)

    sufixo = f"_{tipo}" if tipo else ""
    return (
        f"{camada}/{hostname}/{instante:%Y/%m/%d}/"
        f"{hostname}_{instante:%Y%m%d-%H%M%S}{sufixo}.{extensao}"
    )

CONFIG_BANCO = {
    "host": os.getenv("DB_HOST") or os.getenv("MYSQL_HOST"),
    "port": int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306"),
    "user": os.getenv("DB_USER") or os.getenv("MYSQL_USER"),
    "password": os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or "",
    "database": os.getenv("DB_DATABASE") or os.getenv("DB_NAME") or "monitore",
}

CABECALHO_HARDWARE = [
    "RODADA", "PC_INDUSTRIAL", "DATA", "HORA",
    "CPU_TOTAL_PCT", "RAM_TOTAL_PCT", "RAM_TOTAL_MB",
    "DISCO_TOTAL_PCT", "QTD_PROCESSOS",
]

CABECALHO_PROCESSOS = [
    "RODADA", "PC_INDUSTRIAL", "DATA", "HORA",
    "PID", "PROCESSO", "PROC_CPU_ABSOLUTA_PCT", "PROC_CPU_GLOBAL_PCT",
    "PROC_RAM_PCT", "PROC_RAM_MB",
]


def normalizar_nome(nome):
    texto = unicodedata.normalize("NFD", str(nome or ""))
    return "".join(
        caractere for caractere in texto
        if unicodedata.category(caractere) != "Mn"
    ).strip().upper()


def identificar_componentes(nomes):
    return {
        componente for componente in ("CPU", "RAM", "DISCO")
        if any(componente in normalizar_nome(nome) for nome in nomes)
    }


def consultar_configuracao_pc(hostname):
    if not all((CONFIG_BANCO["host"], CONFIG_BANCO["user"], CONFIG_BANCO["password"])):
        raise ValueError("DB_HOST, DB_USER e DB_PASSWORD precisam estar no .env.dev")

    conexao = mysql.connector.connect(**CONFIG_BANCO)
    try:
        cursor = conexao.cursor(dictionary=True)
        try:
            cursor.execute(
                "SELECT id_pc_industrial, hostname FROM PC_Industrial WHERE hostname = %s",
                (hostname,),
            )
            pc = cursor.fetchone()
            if pc is None:
                raise ValueError(
                    f"hostname '{hostname}' não encontrado em PC_Industrial; "
                    "use --hostname com um hostname cadastrado"
                )

            cursor.execute(
                """
                SELECT c.nome
                  FROM limite_alerta la
                  JOIN componente c ON c.id_componente = la.fk_componente
                 WHERE la.fk_pc_industrial = %s
                """,
                (pc["id_pc_industrial"],),
            )
            nomes = [registro["nome"] for registro in cursor.fetchall()]
        finally:
            cursor.close()
    finally:
        conexao.close()

    componentes = identificar_componentes(nomes)
    if not componentes:
        raise ValueError("nenhum componente CPU/RAM/DISCO configurado para este PC")
    return pc, componentes, nomes


def obter_processos(rodada, hostname, data, hora, nucleos, componentes):
    linhas = []
    for processo in psutil.process_iter([
        "pid", "name", "cpu_percent", "memory_info", "memory_percent",
    ]):
        try:
            info = processo.info
            if "CPU" in componentes:
                absoluta = round(info["cpu_percent"] or 0.0, 2)
                global_pct = round(absoluta / nucleos, 2)
            else:
                absoluta = global_pct = ""

            if "RAM" in componentes:
                memoria = info["memory_info"]
                ram_mb = round(memoria.rss / 1048576, 2) if memoria else 0.0
                ram_pct = round(info["memory_percent"] or 0.0, 2)
            else:
                ram_mb = ram_pct = ""

            linhas.append([
                rodada, hostname, data, hora, info["pid"],
                info["name"] or "Desconhecido",
                absoluta, global_pct, ram_pct, ram_mb,
            ])
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue
    return linhas


def obter_uso_disco():
    total = usado = 0
    vistos = set()
    for particao in psutil.disk_partitions(all=False):
        if particao.device in vistos:
            continue
        vistos.add(particao.device)
        try:
            uso = psutil.disk_usage(particao.mountpoint)
        except (PermissionError, OSError):
            continue
        total += uso.total
        usado += uso.used
    return round(usado / total * 100, 2) if total else 0.0


def enviar_para_bronze(hostname, instante, arquivo_processos, arquivo_hardware,
                       bucket=None, cliente=None):
    """Envia processos antes do hardware e nunca sobrescreve objeto existente."""
    bucket = bucket or os.getenv("S3_BUCKET")
    if not bucket:
        raise ValueError("S3_BUCKET não configurado no .env.dev")

    cliente = cliente or criar_cliente_s3()
    resultados = []

    # O tratamento da gold espera encontrar o _processos.csv irmão.
    for tipo, caminho in (("processos", arquivo_processos), ("hardware", arquivo_hardware)):
        chave = chave_objeto("bronze", hostname, instante, tipo=tipo)
        try:
            if objeto_existe(cliente, bucket, chave):
                print(f"objeto existente, CSV local mantido: {chave}")
                resultados.append((chave, False))
                continue

            with open(caminho, "rb") as arquivo:
                cliente.put_object(
                    Bucket=bucket,
                    Key=chave,
                    Body=arquivo,
                    ContentType="text/csv",
                    IfNoneMatch="*",
                )
            print(f"enviado para bronze: {chave}")
            resultados.append((chave, True))
        except Exception as erro:
            print(f"falha ao enviar {chave}: {erro}. CSV local mantido: {caminho}")
            resultados.append((chave, False))

    return resultados


def main(hostname=None, instante=None, bucket=None, cliente_s3=None):
    identificador = str(hostname or socket.gethostname()).strip()
    if not identificador:
        raise ValueError("não foi possível identificar o hostname")

    pc, componentes, nomes_banco = consultar_configuracao_pc(identificador)
    print(f"hostname: {identificador} | PC: {pc['id_pc_industrial']}")
    print(f"componentes: {sorted(componentes)} ({nomes_banco})")

    capturado_em = instante if isinstance(instante, datetime) else datetime.now(timezone.utc)
    if capturado_em.tzinfo is None:
        capturado_em = capturado_em.replace(tzinfo=timezone.utc)

    sufixo = datetime.now().strftime("%d-%m-%Y_%H-%M-%S")
    arquivo_hardware = f"{sufixo}_CAPTURA_HARDWARE.csv"
    arquivo_processos = f"{sufixo}_CAPTURA_PROCESSOS.csv"
    nucleos = psutil.cpu_count(logical=True) or 1

    with open(arquivo_hardware, "w", newline="", encoding="utf-8-sig") as hw, \
            open(arquivo_processos, "w", newline="", encoding="utf-8-sig") as proc:
        escritor_hw = csv.writer(hw, delimiter=";")
        escritor_proc = csv.writer(proc, delimiter=";")
        escritor_hw.writerow(CABECALHO_HARDWARE)
        escritor_proc.writerow(CABECALHO_PROCESSOS)

        for rodada in range(1, TOTAL_REGISTROS_LIMITE + 1):
            agora = datetime.now()
            data = agora.strftime("%d/%m/%Y")
            hora = agora.strftime("%H:%M:%S")

            if "CPU" in componentes:
                cpu_pct = psutil.cpu_percent(interval=1)
            else:
                cpu_pct = ""
                time.sleep(1)

            if "RAM" in componentes:
                memoria = psutil.virtual_memory()
                ram_pct = round(memoria.percent, 2)
                ram_mb = round(memoria.total / 1048576, 2)
            else:
                ram_pct = ram_mb = ""

            disco_pct = obter_uso_disco() if "DISCO" in componentes else ""

            if componentes.intersection({"CPU", "RAM"}):
                linhas_proc = obter_processos(
                    rodada, identificador, data, hora, nucleos, componentes,
                )
            else:
                linhas_proc = []

            escritor_hw.writerow([
                rodada, identificador, data, hora,
                round(cpu_pct, 2) if cpu_pct != "" else "",
                ram_pct, ram_mb, disco_pct, len(linhas_proc),
            ])
            escritor_proc.writerows(linhas_proc)
            hw.flush()
            proc.flush()
            print(f"rodada {rodada}/{TOTAL_REGISTROS_LIMITE} | processos: {len(linhas_proc)}")

            if rodada < TOTAL_REGISTROS_LIMITE:
                time.sleep(INTERVALO_SEGUNDOS)

    resultados = enviar_para_bronze(
        identificador, capturado_em, arquivo_processos, arquivo_hardware,
        bucket=bucket, cliente=cliente_s3,
    )
    for chave, enviado in resultados:
        print(f"bronze: {chave} -> {'enviado' if enviado else 'mantido localmente'}")
    return resultados


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Captura real de hardware/processos para a camada bronze/"
    )
    parser.add_argument(
        "--hostname", default=None,
        help="hostname cadastrado em PC_Industrial (padrão: hostname da máquina)",
    )
    parser.add_argument("--rodadas", type=int, default=TOTAL_REGISTROS_LIMITE)
    parser.add_argument("--intervalo", type=int, default=INTERVALO_SEGUNDOS)
    args = parser.parse_args()

    TOTAL_REGISTROS_LIMITE = args.rodadas
    INTERVALO_SEGUNDOS = args.intervalo
    main(hostname=args.hostname)
