"""Tratamento unificado silver -> gold.

Gera, em uma unica execucao, todas as saidas que antes estavam espalhadas
por tratamento.py, tratamento-amanda.py, tratamento-duda.py e
arthur/tratamento-arthur.py:

- dashboard de torre: JSON datado + latest.json por hostname;
- dashboard de processos (Amanda): processos_atencao.json;
- panorama operacional (Duda): PANORAMA_TORRES.json e
  PANORAMA_ANALISE_COMPONENTES.json;
- dashboard preditiva (Isaac): {HOSTNAME}/ultimas-24h.json;
- dashboard gerencial (Arthur): historico_hardware.json, resumo_hardware.json,
  status_pcs.json, status_torres.json, saude_mineradoras.json, alertas.json,
  alertas_diarios.json, processos_destaque.json, resumo_gerencial.json e
  dashboard.json.

O historico_processos.json e compartilhado pelas dashboards de processos e
gerencial: ele preserva todas as colunas originais da silver e acrescenta os
campos calculados por cada uma, sem descartar nenhum campo.

Modos de execucao:
- Evento S3 (lambda_handler): recalcula todas as dashboards usando a silver.
- torre_handler: processa somente um objeto, para a dashboard de Jeff.
- Lote (main/executar): le toda a silver local ou do S3 e grava todas as saidas.
- Local com --bucket: le prata/ no S3 e publica os JSONs em gold/.
"""

import argparse
import csv
import glob
import hashlib
import io
import json
import math
import os
import re
import shutil
import statistics
import tempfile
import unicodedata
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote_plus
from zoneinfo import ZoneInfo

import boto3
from botocore.exceptions import ClientError
import mysql.connector

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RAIZ_PROJETO = Path(BASE_DIR).parent
PASTA_SILVER = os.getenv("MONITORE_SILVER_DIR") or str(RAIZ_PROJETO / "silver")
PASTA_GOLD = os.getenv(
    "MONITORE_GOLD_DIR",
    str(RAIZ_PROJETO / "gold"),
)
PASTA_OURO = os.getenv("MONITORE_OURO_DIR", PASTA_GOLD)

REGEX_TIMESTAMP = re.compile(r"_(\d{8}-\d{6})(?:_[^/]+)?\.[^.]+$")
REGEX_TIMESTAMP_LOCAL = re.compile(
    r"(\d{2})-(\d{2})-(\d{4})_(\d{2})-(\d{2})-(\d{2})"
)

COMPONENTES = {
    "CPU": {
        "colunas": ("CPU_TOTAL_PCT",),
        "coluna": "CPU_TOTAL_PCT",
        "chave": "cpu",
        "label": "CPU",
        "cor": "#ffd741",
        "aliases": ("cpu", "processador"),
    },
    "RAM": {
        "colunas": ("RAM_TOTAL_PCT",),
        "coluna": "RAM_TOTAL_PCT",
        "chave": "ram",
        "label": "RAM",
        "cor": "#3498db",
        "aliases": ("ram", "memoria", "memoriaram"),
    },
    "DISCO": {
        "colunas": ("DISCO_TOTAL_PCT", "DISCO_USO_PCT"),
        "coluna": "DISCO_TOTAL_PCT",
        "chave": "disco",
        "label": "Disco",
        "cor": "#c49af5",
        "aliases": ("disco", "armazenamento", "hd", "ssd"),
    },
}

STATUS_JSON = {
    "Normal": "NORMAL",
    "Atenção": "ALERTA",
    "Crítico": "CRÍTICO",
}

NIVEIS = ("Normal", "Atenção", "Crítico")
PRIORIDADE = {"Desconhecido": -1, "Normal": 0, "Atenção": 1, "Crítico": 2}
CORES = {"Normal": "#3ddc57", "Atenção": "#ffd741", "Crítico": "#ff4d4d"}

def carregar_env():
    """Carrega configuracao local sem sobrescrever o ambiente do processo."""
    for nome in (".env.dev", ".env"):
        caminho = RAIZ_PROJETO / nome
        if not caminho.is_file():
            continue
        for linha in caminho.read_text(encoding="utf-8-sig").splitlines():
            texto = linha.strip()
            if not texto or texto.startswith("#") or "=" not in texto:
                continue
            chave, valor = texto.split("=", 1)
            chave = chave.strip()
            if chave:
                os.environ.setdefault(chave, valor.strip().strip('"').strip("'"))


def configurar_banco():
    return {
        "host": os.getenv("DB_HOST") or os.getenv("MYSQL_HOST") or "localhost",
        "user": os.getenv("DB_USER") or os.getenv("MYSQL_USER") or "root",
        "password": os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or "",
        "database": os.getenv("DB_DATABASE") or os.getenv("MYSQL_DATABASE") or os.getenv("DB_NAME") or "monitore",
        "port": int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306"),
        "connection_timeout": 10,
        # Permite empacotar no Windows para Lambda Linux sem extensoes nativas.
        "use_pure": True,
    }


CONFIG_BANCO = configurar_banco()

CAMPOS_PROCESSO = (
    "PROC_CPU_ABSOLUTA_PCT",
    "PROC_CPU_GLOBAL_PCT",
    "PROC_RAM_PCT",
    "PROC_RAM_MB",
)

COMPONENTES_PROCESSO = {
    "CPU": {
        "coluna": "PROC_CPU_GLOBAL_PCT",
        "aliases": ["cpu", "processador"],
    },
    "RAM": {
        "coluna": "PROC_RAM_PCT",
        "aliases": ["ram", "memoria", "memoriaram"],
    },
}

LOTE_PATTERN = re.compile(r"\d{2}-\d{2}-\d{4}_\d{2}-\d{2}-\d{2}_[^/]+")


# ---------------------------------------------------------------------------
# Chaves, datas e conversoes
# ---------------------------------------------------------------------------

def hostname_da_chave(chave):
    partes = str(chave or "").split("/", 2)
    if len(partes) < 2 or not partes[1]:
        raise ValueError(f"chave invalida: {chave}")
    return partes[1]


def instante_da_chave(chave):
    nome = str(chave or "").rsplit("/", 1)[-1]
    encontrado = REGEX_TIMESTAMP.search(nome)
    if not encontrado:
        raise ValueError(f"chave sem timestamp: {chave}")
    return datetime.strptime(
        encontrado.group(1), "%Y%m%d-%H%M%S"
    ).replace(tzinfo=timezone.utc)


def instante_do_nome(nome):
    """Aceita o nome novo (AAAAMMDD-HHMMSS) e o antigo (DD-MM-AAAA_HH-MM-SS)."""
    nome = str(nome or "").rsplit("/", 1)[-1]
    encontrado = REGEX_TIMESTAMP.search(nome)
    if encontrado:
        return datetime.strptime(
            encontrado.group(1), "%Y%m%d-%H%M%S"
        ).replace(tzinfo=timezone.utc)
    encontrado = REGEX_TIMESTAMP_LOCAL.search(nome)
    if encontrado:
        dia, mes, ano, hora, minuto, segundo = encontrado.groups()
        return datetime(
            int(ano), int(mes), int(dia), int(hora), int(minuto), int(segundo),
            tzinfo=timezone.utc,
        )
    return None


def chave_objeto(camada, hostname, instante=None, tipo=None, extensao="json"):
    """Monta {camada}/{hostname}/AAAA/MM/DD/{hostname}_AAAAMMDD-HHMMSS[_tipo].ext."""
    hostname = str(hostname or "").strip()
    if not hostname or "/" in hostname or "\\" in hostname:
        raise ValueError("hostname invalido")

    instante = datetime.now(timezone.utc) if instante is None else instante
    if isinstance(instante, datetime):
        instante = (
            instante.replace(tzinfo=timezone.utc)
            if instante.tzinfo is None
            else instante
        )
        instante = instante.astimezone(timezone.utc)
    else:
        instante = datetime.fromisoformat(
            str(instante).strip().replace("Z", "+00:00")
        ).astimezone(timezone.utc)

    sufixo = f"_{tipo}" if tipo else ""
    return (
        f"{camada}/{hostname}/{instante:%Y/%m/%d}/"
        f"{hostname}_{instante:%Y%m%d-%H%M%S}{sufixo}.{extensao}"
    )


def caminho_torre_local(hostname, instante, raiz=None):
    instante = instante or datetime.now(timezone.utc)
    if instante.tzinfo is None:
        instante = instante.replace(tzinfo=timezone.utc)
    instante = instante.astimezone(timezone.utc)
    raiz = raiz or PASTA_GOLD
    return os.path.join(
        raiz, hostname, f"{instante:%Y}", f"{instante:%m}", f"{instante:%d}",
        f"{hostname}_{instante:%Y%m%d-%H%M%S}.json",
    )


def iso_utc(instante):
    if instante is None:
        return ""
    if instante.tzinfo is None:
        instante = instante.replace(tzinfo=timezone.utc)
    return instante.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def numero_exato(valor):
    """Converte para float sem arredondar (Amanda/Arthur/Duda)."""
    if valor is None:
        return None
    texto = str(valor).strip().replace(",", ".")
    if texto.upper() in ("", "NA", "N/A", "NONE", "NULL"):
        return None
    try:
        resultado = float(texto)
    except (ValueError, TypeError):
        return None
    return resultado if math.isfinite(resultado) else None


def numero(valor):
    """Converte para float com duas casas (formato antigo da dashboard de torre)."""
    resultado = numero_exato(valor)
    return None if resultado is None else round(resultado, 2)


def dois_casas(valor):
    return None if valor is None else round(valor, 2)


def data_iso(valor):
    try:
        return datetime.strptime(str(valor), "%d/%m/%Y").strftime("%Y-%m-%d")
    except (ValueError, TypeError):
        return ""


def timestamp_parts(data, hora):
    texto = f"{str(data or '').strip()} {str(hora or '').strip()}".strip()
    if not texto:
        return None
    for formato in ("%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M"):
        try:
            return datetime.strptime(texto, formato)
        except (ValueError, TypeError):
            continue
    return None


def parse_data_hora_csv(data, hora):
    return datetime.strptime(f"{data} {hora}", "%d/%m/%Y %H:%M:%S")


def normalizar_nome(valor):
    texto = unicodedata.normalize("NFD", str(valor or "").lower())
    texto = "".join(c for c in texto if unicodedata.category(c) != "Mn")
    return "".join(c for c in texto if c.isalnum())


def identificar_componente(nome):
    normalizado = normalizar_nome(nome)
    for componente, configuracao in COMPONENTES.items():
        if any(alias in normalizado for alias in configuracao["aliases"]):
            return componente
    return None


def registrar_tempo():
    return datetime.now(fuso_capturas()).isoformat(timespec="seconds")


def fuso_capturas():
    return ZoneInfo(os.getenv("MONITORE_FUSO_CAPTURAS", "America/Sao_Paulo"))


# ---------------------------------------------------------------------------
# Leitura de CSV / JSON / S3
# ---------------------------------------------------------------------------

def ler_csv_texto(texto):
    leitor = csv.DictReader(io.StringIO(texto.lstrip("\ufeff")), delimiter=";")
    return [
        {
            coluna.strip(): (valor.strip() if valor is not None else "")
            for coluna, valor in linha.items()
            if coluna is not None
        }
        for linha in leitor
    ]


def ler_csv(caminho):
    with open(caminho, "r", newline="", encoding="utf-8-sig") as arquivo:
        return ler_csv_texto(arquivo.read())


def ler_hardware_entrada(origem):
    """Aceita caminho de arquivo, texto CSV ou bytes."""
    if isinstance(origem, (bytes, bytearray)):
        return ler_csv_texto(bytes(origem).decode("utf-8-sig"))
    texto = str(origem)
    if "\n" in texto or "\r" in texto:
        return ler_csv_texto(texto)
    if os.path.exists(texto):
        return ler_csv(texto)
    return ler_csv_texto(texto)


def criar_cliente_s3():
    from botocore.config import Config

    return boto3.client(
        "s3", region_name=os.getenv("AWS_REGION") or None,
        config=Config(connect_timeout=5, read_timeout=20,
                      retries={"total_max_attempts": 2, "mode": "standard"}),
    )


def ler_objeto(cliente, bucket, chave):
    corpo = cliente.get_object(Bucket=bucket, Key=chave)["Body"]
    return corpo.read() if hasattr(corpo, "read") else str(corpo).encode("utf-8")


def listar_objetos(cliente, bucket, prefixo):
    paginador = cliente.get_paginator("list_objects_v2")
    for pagina in paginador.paginate(Bucket=bucket, Prefix=prefixo):
        for item in pagina.get("Contents", []):
            yield item["Key"]


def json_para_bytes(dados):
    return (json.dumps(dados, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def escrever_json_local(caminho, dados):
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as arquivo:
        json.dump(dados, arquivo, ensure_ascii=False, indent=2)
        arquivo.write("\n")


# ---------------------------------------------------------------------------
# MySQL
# ---------------------------------------------------------------------------

def carregar_dados_banco():
    if not all((CONFIG_BANCO["host"], CONFIG_BANCO["user"], CONFIG_BANCO["password"])):
        raise RuntimeError(
            "DB_HOST, DB_USER e DB_PASSWORD precisam estar configurados "
            "(variaveis de ambiente da Lambda ou .env.dev no local)."
        )

    conexao = mysql.connector.connect(**CONFIG_BANCO)
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute(
            """
            SELECT
                pc.id_pc_industrial,
                pc.hostname,
                pc.status_operacional,
                pc.fk_torre,
                t.codigo AS codigo_torre,
                t.nome AS nome_torre,
                t.monitoramento_ativo,
                t.fk_mineradora,
                e.razao_social AS mineradora
            FROM PC_Industrial pc
            INNER JOIN torre t ON t.id_torre = pc.fk_torre
            INNER JOIN empresa e ON e.id_empresa = t.fk_mineradora
            """
        )
        pcs = cursor.fetchall()

        cursor.execute(
            """
            SELECT
                la.fk_pc_industrial,
                c.nome AS componente,
                la.atencao,
                la.critico,
                la.limite_alerta_diario
            FROM limite_alerta la
            INNER JOIN componente c ON c.id_componente = la.fk_componente
            """
        )
        limites = cursor.fetchall()
        return pcs, limites
    finally:
        conexao.close()


def montar_mapa_pcs(registros):
    return {
        str(pc.get("hostname") or "").strip(): pc
        for pc in registros
        if pc.get("hostname")
    }


def montar_mapa_limites(registros):
    mapa = {}
    for registro in registros:
        componente = identificar_componente(registro.get("componente"))
        if componente is None:
            print("AVISO: componente nao reconhecido no banco:", registro.get("componente"))
            continue
        mapa[(registro["fk_pc_industrial"], componente)] = {
            "atencao": numero_exato(registro.get("atencao")),
            "critico": numero_exato(registro.get("critico")),
            "diario": numero_exato(registro.get("limite_alerta_diario")),
        }
    return mapa


def montar_mapa_pcs_sem_banco(registros_processos):
    hostnames = sorted({
        str(r.get("PC_INDUSTRIAL") or "").strip()
        for r in registros_processos
        if str(r.get("PC_INDUSTRIAL") or "").strip()
    })
    mapa = {}
    for indice, hostname in enumerate(hostnames, start=1):
        mapa[hostname] = {
            "id_pc_industrial": indice,
            "hostname": hostname,
            "status_operacional": "Ativo",
            "fk_torre": indice,
            "codigo_torre": f"TORRE-{indice:02d}",
            "nome_torre": f"Torre {indice:02d}",
            "monitoramento_ativo": 1,
            "fk_mineradora": ((indice - 1) // 2) + 1,
            "mineradora": f"Mineradora {((indice - 1) // 2) + 1}",
        }
    return mapa, {}


# ---------------------------------------------------------------------------
# Classificacao compartilhada
# ---------------------------------------------------------------------------

def classificar_nivel(valor, limite):
    """Classificacao usada por processos e gerencial."""
    if valor is None:
        return "Sem dados"
    atencao = limite.get("atencao")
    critico = limite.get("critico")
    if atencao is None or critico is None or atencao >= critico:
        return "Sem limite"
    if valor >= critico:
        return "Crítico"
    if valor >= atencao:
        return "Atenção"
    return "Normal"


def classificar_alerta_torre(valor, limite):
    """Classificacao usada pelo payload da torre (mantem o comportamento antigo)."""
    if valor is None:
        return "Sem dados"
    atencao = limite.get("atencao")
    critico = limite.get("critico")
    if atencao is None and critico is None:
        return "Sem limite"
    if critico is not None and valor >= critico:
        return "Crítico"
    if atencao is not None and valor >= atencao:
        return "Atenção"
    return "Normal"


def pior_nivel(niveis):
    pior = "Normal"
    for nivel in niveis:
        if PRIORIDADE.get(nivel, 0) > PRIORIDADE.get(pior, 0):
            pior = nivel
    return pior


def pior_estado(estados):
    return max(estados, key=PRIORIDADE.get, default="Normal")


def limites_pc(limites, id_pc):
    return {
        componente: limites.get(
            (id_pc, componente), {"atencao": None, "critico": None}
        )
        for componente in COMPONENTES_PROCESSO
    }


def componentes_configurados(limites, id_pc):
    return [
        componente for componente in COMPONENTES
        if limites.get((id_pc, componente), {}).get("atencao") is not None
    ]


def valor_do_componente(registro, configuracao):
    for coluna in configuracao["colunas"]:
        valor = numero(registro.get(coluna))
        if valor is not None:
            return valor
    return None


# ---------------------------------------------------------------------------
# JEFF — Dashboard de torre (payload por captura + latest.json)
# ---------------------------------------------------------------------------

def deduplicar_alertas(alertas):
    """No historico, mantem o alerta mais grave por componente/minuto."""
    melhores = {}
    for alerta in alertas:
        chave = (alerta["DATA"], alerta["COMPONENTE"], str(alerta["HORA"])[:5])
        candidato = (
            1 if alerta["TIPO_ALERTA"] == "Crítico" else 0,
            alerta["VALOR"] if alerta["VALOR"] is not None else float("-inf"),
            str(alerta["HORA"]),
        )
        if chave not in melhores or candidato > melhores[chave][0]:
            melhores[chave] = (candidato, alerta)

    return [
        alerta
        for _, alerta in sorted(
            melhores.values(),
            key=lambda item: (
                data_iso(item[1]["DATA"]),
                str(item[1]["HORA"]),
                item[1]["COMPONENTE"],
            ),
        )
    ]


def construir_payload_torre(
    hardware, mapa_pcs, limites, identificador, capturado_em, hostname
):
    ultimos = {}
    alertas = []

    for registro in hardware:
        pc_hostname = str(registro.get("PC_INDUSTRIAL") or "").strip()
        pc = mapa_pcs.get(pc_hostname)
        if pc is None:
            continue

        id_pc = pc["id_pc_industrial"]
        instante = timestamp_parts(registro.get("DATA"), registro.get("HORA"))
        anterior = ultimos.get(pc_hostname)
        if (
            anterior is None
            or (instante is not None and (anterior[0] is None or instante >= anterior[0]))
        ):
            ultimos[pc_hostname] = (instante, registro, pc)

        for nome, configuracao in COMPONENTES.items():
            limite = limites.get((id_pc, nome))
            if limite is None:
                continue

            valor = valor_do_componente(registro, configuracao)
            status = classificar_alerta_torre(valor, limite)
            if status not in ("Atenção", "Crítico"):
                continue

            alertas.append({
                "DATA": registro.get("DATA"),
                "HORA": registro.get("HORA"),
                "PC_INDUSTRIAL": pc_hostname,
                "COMPONENTE": nome,
                "VALOR": valor,
                "LIMITE_ATENCAO": dois_casas(limite.get("atencao")),
                "LIMITE_CRITICO": dois_casas(limite.get("critico")),
                "TIPO_ALERTA": status,
                "MINERADORA": pc.get("mineradora"),
            })

    monitorados = []
    totais = [0] * len(COMPONENTES)

    for _, registro, pc in ultimos.values():
        id_pc = pc["id_pc_industrial"]
        for indice, (nome, configuracao) in enumerate(COMPONENTES.items()):
            limite = limites.get((id_pc, nome))
            if limite is None:
                continue

            valor = valor_do_componente(registro, configuracao)
            status = classificar_alerta_torre(valor, limite)
            if status not in STATUS_JSON:
                continue

            status_json = STATUS_JSON[status]
            monitorados.append({
                "componente": configuracao["label"],
                "valor": valor,
                "status": status_json,
            })
            if status_json in ("ALERTA", "CRÍTICO"):
                totais[indice] = 1

    pc_base = next(iter(ultimos.values()))[2] if ultimos else {}
    hostname_base = next(iter(ultimos), "")
    id_pc_base = pc_base.get("id_pc_industrial")

    componentes_json = {}
    limites_json = {}
    cores_json = {}
    for nome, configuracao in COMPONENTES.items():
        chave = configuracao["chave"]
        limite = limites.get((id_pc_base, nome), {}) if id_pc_base else {}
        componentes_json[chave] = {
            "label": configuracao["label"],
            "cor": configuracao["cor"],
            "corLimite": configuracao["cor"],
            "alerta": dois_casas(limite.get("atencao")),
            "critico": dois_casas(limite.get("critico")),
        }
        limites_json[chave] = dois_casas(limite.get("diario")) or 10
        cores_json[chave] = configuracao["cor"]

    alertas_com_data = [(data_iso(alerta["DATA"]), alerta) for alerta in alertas]
    datas = sorted({dia for dia, _ in alertas_com_data if dia})
    serie_diaria = {
        configuracao["chave"]: [
            sum(
                1
                for dia, alerta in alertas_com_data
                if dia == data and alerta["COMPONENTE"] == nome
            )
            for data in datas
        ]
        for nome, configuracao in COMPONENTES.items()
    }

    capturado_em = capturado_em or iso_utc(datetime.now(timezone.utc))
    dia = capturado_em[:10]

    return {
        "geradoEm": iso_utc(datetime.now(timezone.utc)),
        "identificador": identificador,
        "hostname": hostname or hostname_base,
        "capturadoEm": capturado_em,
        "componentesMonitorados": monitorados,
        "torre": {
            "id": pc_base.get("fk_torre"),
            "codigo": pc_base.get("codigo_torre"),
            "nome": pc_base.get("nome_torre"),
            "mineradora": pc_base.get("mineradora"),
            "hostname": hostname or hostname_base,
        },
        "componentes": componentes_json,
        "barrasAlertas": {
            "totais": totais,
            "limites": [limites_json[c["chave"]] for c in COMPONENTES.values()],
            "cor": COMPONENTES["CPU"]["cor"],
            "periodo": "dia do arquivo mais recente",
            "dataIso": dia,
            "data": f"{dia[8:10]}/{dia[5:7]}/{dia[:4]}" if len(dia) == 10 else "",
            "inicio": f"{dia}T00:00:00.000Z" if dia else "",
            "fim": f"{dia}T23:59:59.999Z" if dia else "",
        },
        "alertasDiarios": {
            "datas": datas,
            "exemplo": [False] * len(datas),
            "serie": serie_diaria,
            "limites": limites_json,
            "cores": cores_json,
        },
        "historico": [
            {
                "dataHora": f"{alerta['DATA']} {alerta['HORA']}".strip(),
                "mineradora": alerta["MINERADORA"],
                "componente": alerta["COMPONENTE"],
                "valor": alerta["VALOR"],
                "alerta": alerta["LIMITE_ATENCAO"],
                "critico": alerta["LIMITE_CRITICO"],
                "status": "CRÍTICO" if alerta["TIPO_ALERTA"] == "Crítico" else "ATENÇÃO",
            }
            for alerta in deduplicar_alertas(alertas)
        ],
    }


def processar_captura(
    origem,
    arquivo_processos=None,
    identificador="",
    capturado_em=None,
    hostname=None,
    local=False,
    mapa_pcs=None,
    limites=None,
):
    """Processa um CSV silver (caminho ou texto) e devolve o payload da torre."""
    print("-" * 60)
    print("processando captura:", identificador)

    hardware = ler_hardware_entrada(origem)
    if mapa_pcs is None or limites is None:
        registros_pcs, registros_limites = carregar_dados_banco()
        mapa_pcs = montar_mapa_pcs(registros_pcs)
        limites = montar_mapa_limites(registros_limites)

    print("PCs encontrados no banco:", len(mapa_pcs))
    print("limites carregados:", len(limites))

    payload = construir_payload_torre(
        hardware, mapa_pcs, limites, identificador, capturado_em, hostname,
    )

    print("tratamento concluido")
    print("hardware tratado:", len(hardware))
    print("alertas identificados:", len(payload["historico"]))
    return payload


# ---------------------------------------------------------------------------
# S3 / Lambda (modo por objeto, mantido para a dashboard de torre)
# ---------------------------------------------------------------------------

def processar_chave_s3(bucket, chave, cliente=None, local=False):
    """Silver (_hardware.csv) -> JSON datado e latest.json na gold."""
    if not chave.startswith("silver/") or not chave.endswith("_hardware.csv"):
        raise ValueError(f"chave de silver invalida: {chave}")

    cliente = cliente or criar_cliente_s3()
    instante = instante_da_chave(chave)
    hostname = hostname_da_chave(chave)
    texto = ler_objeto(cliente, bucket, chave).decode("utf-8-sig")
    identificador = chave.rsplit("/", 1)[-1].replace("_hardware.csv", "")

    payload = processar_captura(
        texto,
        identificador=identificador,
        capturado_em=iso_utc(instante),
        hostname=hostname,
    )

    chave_gold = chave_objeto("gold", hostname, instante, extensao="json")
    corpo = json_para_bytes(payload)
    for destino in (chave_gold, f"gold/{hostname}/latest.json"):
        cliente.put_object(
            Bucket=bucket,
            Key=destino,
            Body=corpo,
            ContentType="application/json",
        )
        print(f"silver -> gold: {destino}")

    return {"chave": chave_gold, "latest": f"gold/{hostname}/latest.json"}


def torre_handler(event, context, cliente=None):
    cliente = cliente or criar_cliente_s3()
    processados = []

    for registro in (event or {}).get("Records", []):
        objeto = registro.get("s3", {})
        chave = unquote_plus(objeto.get("object", {}).get("key", ""))
        bucket = objeto.get("bucket", {}).get("name")

        if not bucket or not chave.startswith("silver/") or not chave.endswith("_hardware.csv"):
            continue

        processados.append(processar_chave_s3(bucket, chave, cliente=cliente))

    return {"statusCode": 200, "body": {"processados": processados}}


def lote_handler(event=None, context=None, cliente=None):
    """Handler agendado: gera todas as dashboards a partir da silver do S3."""
    evento = event or {}
    bucket = evento.get("bucket") or os.getenv("S3_BUCKET")
    if not bucket:
        raise ValueError("S3_BUCKET nao configurado para o lote")

    print("[INICIO-V2] Criando cliente S3", flush=True)
    cliente = cliente or criar_cliente_s3()
    print("[INICIO-V2] Cliente S3 pronto; iniciando lote", flush=True)
    referencia = None
    texto = evento.get("referencia")
    if texto:
        referencia = datetime.fromisoformat(
            str(texto).strip().replace("Z", "+00:00")
        )
        if referencia.tzinfo:
            referencia = referencia.astimezone(fuso_capturas()).replace(tzinfo=None)

    try:
        resultado = executar(
            origem="s3",
            bucket=bucket,
            cliente=cliente,
            referencia=referencia,
            sem_banco=bool(evento.get("sem_banco")),
        )
    except FileNotFoundError:
        return {
            "statusCode": 200,
            "body": {"mensagem": "nenhum CSV na silver", "vazio": True},
        }
    return {"statusCode": 200, "body": resultado}


# ---------------------------------------------------------------------------
# AMANDA — Dashboard de processos e historico compartilhado com Arthur
# ---------------------------------------------------------------------------

def enriquecer_processos(registros, mapa_pcs):
    """Preserva todas as colunas originais e acrescenta os campos de contexto."""
    enriquecidos = []
    for registro in registros:
        hostname = str(registro.get("PC_INDUSTRIAL") or "").strip()
        pc = mapa_pcs.get(hostname)
        if pc is None:
            continue

        item = dict(registro)
        instante = None
        try:
            instante = parse_data_hora_csv(registro["DATA"], registro["HORA"])
            item["DATA_HORA"] = instante.isoformat(timespec="seconds")
        except (KeyError, ValueError):
            item["DATA_HORA"] = ""

        item.update({
            "ID_PC_INDUSTRIAL": pc["id_pc_industrial"],
            "ID_TORRE": pc["fk_torre"],
            "CODIGO_TORRE": pc.get("codigo_torre"),
            "NOME_TORRE": pc.get("nome_torre"),
            "ID_MINERADORA": pc.get("fk_mineradora"),
            "MINERADORA": pc.get("mineradora"),
        })
        for campo in CAMPOS_PROCESSO:
            item[campo] = numero_exato(registro.get(campo))
        item["PROCESSO"] = str(registro.get("PROCESSO") or "").strip()
        item["PID"] = str(registro.get("PID") or "").strip()
        item["RODADA"] = str(registro.get("RODADA") or "").strip()
        enriquecidos.append(item)

    return sorted(enriquecidos, key=lambda r: str(r.get("DATA_HORA") or ""))


def avaliar_processos(processos, limites):
    ocorrencias = []
    for p in processos:
        if not p.get("DATA_HORA"):
            continue
        id_pc = p["ID_PC_INDUSTRIAL"]
        limites_do_pc = limites_pc(limites, id_pc)
        avaliacoes = {}

        for componente, configuracao in COMPONENTES_PROCESSO.items():
            valor = p.get(configuracao["coluna"])
            limite = limites_do_pc[componente]
            nivel = classificar_nivel(valor, limite)
            avaliacoes[componente] = {
                "valor": valor,
                "nivel": nivel,
                "limite_atencao": limite["atencao"],
                "limite_critico": limite["critico"],
            }

        niveis_relevantes = [
            avaliacao["nivel"]
            for avaliacao in avaliacoes.values()
            if avaliacao["nivel"] in PRIORIDADE
        ]
        nivel_geral = pior_nivel(niveis_relevantes) if niveis_relevantes else "Normal"

        ocorrencias.append({
            "DATA_HORA": p["DATA_HORA"],
            "DATA": p.get("DATA"),
            "HORA": p.get("HORA"),
            "RODADA": p.get("RODADA"),
            "ID_PC_INDUSTRIAL": id_pc,
            "PC_INDUSTRIAL": p.get("PC_INDUSTRIAL"),
            "ID_TORRE": p.get("ID_TORRE"),
            "CODIGO_TORRE": p.get("CODIGO_TORRE"),
            "NOME_TORRE": p.get("NOME_TORRE"),
            "ID_MINERADORA": p.get("ID_MINERADORA"),
            "MINERADORA": p.get("MINERADORA"),
            "PID": p.get("PID"),
            "PROCESSO": p.get("PROCESSO"),
            "CPU_PCT": p.get("PROC_CPU_GLOBAL_PCT"),
            "CPU_ABSOLUTA_PCT": p.get("PROC_CPU_ABSOLUTA_PCT"),
            "RAM_PCT": p.get("PROC_RAM_PCT"),
            "RAM_MB": p.get("PROC_RAM_MB"),
            "NIVEL_CPU": avaliacoes["CPU"]["nivel"],
            "NIVEL_RAM": avaliacoes["RAM"]["nivel"],
            "NIVEL": nivel_geral,
            "COR": CORES.get(nivel_geral),
        })

    return ocorrencias


def consolidar_processos(ocorrencias):
    """Consolida por nome de processo e torre, mantendo pior nivel e picos."""
    por_processo = {}

    for oc in ocorrencias:
        nome = str(oc.get("PROCESSO") or "").strip()
        if not nome:
            continue
        id_torre = oc.get("ID_TORRE")
        chave = (nome.lower(), str(id_torre) if id_torre is not None else "")
        atual = por_processo.get(chave)
        if atual is None:
            atual = {
                "processo": nome,
                "nivel": oc["NIVEL"],
                "nivel_atual": oc["NIVEL"],
                "cor": CORES.get(oc["NIVEL"]),
                "ocorrencias": 0,
                "pcs_afetados": set(),
                "ids_pcs_afetados": set(),
                "torres_afetadas": set(),
                "ids_torres_afetadas": set(),
                "mineradoras_afetadas": set(),
                "ids_mineradoras_afetadas": set(),
                "pico_cpu_pct": None,
                "pico_ram_pct": None,
                "pico_ram_mb": None,
                "ultima_ocorrencia": oc["DATA_HORA"],
                "primeira_ocorrencia_alerta": (
                    oc["DATA_HORA"] if oc["NIVEL"] in ("Crítico", "Atenção") else None
                ),
                "alerta_referencia": None,
                "alertas": [],
            }
            por_processo[chave] = atual

        atual["ocorrencias"] += 1
        if oc.get("PC_INDUSTRIAL"):
            atual["pcs_afetados"].add(oc["PC_INDUSTRIAL"])
        if oc.get("ID_PC_INDUSTRIAL") is not None:
            atual["ids_pcs_afetados"].add(oc["ID_PC_INDUSTRIAL"])
        if oc.get("NOME_TORRE"):
            atual["torres_afetadas"].add(oc["NOME_TORRE"])
        if oc.get("ID_TORRE") is not None:
            atual["ids_torres_afetadas"].add(oc["ID_TORRE"])
        if oc.get("MINERADORA"):
            atual["mineradoras_afetadas"].add(oc["MINERADORA"])
        if oc.get("ID_MINERADORA") is not None:
            atual["ids_mineradoras_afetadas"].add(oc["ID_MINERADORA"])

        atual["nivel_atual"] = oc["NIVEL"]

        if oc["NIVEL"] in ("Crítico", "Atenção"):
            if PRIORIDADE.get(oc["NIVEL"], 0) > PRIORIDADE.get(atual["nivel"], 0):
                atual["nivel"] = oc["NIVEL"]
                atual["cor"] = CORES.get(oc["NIVEL"])
        elif oc["NIVEL"] == "Normal":
            atual["nivel"] = "Normal"
            atual["cor"] = CORES.get("Normal")
            atual["primeira_ocorrencia_alerta"] = None
            atual["alerta_referencia"] = None

        if oc["NIVEL"] in ("Crítico", "Atenção"):
            candidato = {
                "data_hora": oc["DATA_HORA"],
                "data": oc.get("DATA"),
                "hora": oc.get("HORA"),
                "pc": oc.get("PC_INDUSTRIAL"),
                "id_pc": oc.get("ID_PC_INDUSTRIAL"),
                "torre": oc.get("NOME_TORRE"),
                "id_torre": oc.get("ID_TORRE"),
                "codigo_torre": oc.get("CODIGO_TORRE"),
                "mineradora": oc.get("MINERADORA"),
                "pid": oc.get("PID"),
                "cpu_pct": oc.get("CPU_PCT"),
                "ram_pct": oc.get("RAM_PCT"),
                "ram_mb": oc.get("RAM_MB"),
                "nivel": oc["NIVEL"],
                "componente": (
                    "CPU"
                    if PRIORIDADE.get(oc.get("NIVEL_CPU"), 0)
                    >= PRIORIDADE.get(oc.get("NIVEL_RAM"), 0)
                    else "RAM"
                ),
                "valor_componente": (
                    oc.get("CPU_PCT")
                    if PRIORIDADE.get(oc.get("NIVEL_CPU"), 0)
                    >= PRIORIDADE.get(oc.get("NIVEL_RAM"), 0)
                    else oc.get("RAM_PCT")
                ),
            }
            atual_ref = atual.get("alerta_referencia")
            if (
                atual_ref is None
                or PRIORIDADE.get(candidato["nivel"], 0) > PRIORIDADE.get(atual_ref["nivel"], 0)
                or (
                    PRIORIDADE.get(candidato["nivel"], 0) == PRIORIDADE.get(atual_ref["nivel"], 0)
                    and candidato["data_hora"] >= atual_ref["data_hora"]
                )
            ):
                atual["alerta_referencia"] = candidato

        for campo_pico, campo_oc in (
            ("pico_cpu_pct", "CPU_PCT"),
            ("pico_ram_pct", "RAM_PCT"),
            ("pico_ram_mb", "RAM_MB"),
        ):
            valor = oc.get(campo_oc)
            if valor is None:
                continue
            if atual[campo_pico] is None or valor > atual[campo_pico]:
                atual[campo_pico] = valor

        if oc["DATA_HORA"] > atual["ultima_ocorrencia"]:
            atual["ultima_ocorrencia"] = oc["DATA_HORA"]

        if oc["NIVEL"] in ("Crítico", "Atenção"):
            if (
                atual.get("primeira_ocorrencia_alerta") is None
                or oc["DATA_HORA"] < atual["primeira_ocorrencia_alerta"]
            ):
                atual["primeira_ocorrencia_alerta"] = oc["DATA_HORA"]
            atual["alertas"].append({
                "data_hora": oc["DATA_HORA"],
                "pc": oc.get("PC_INDUSTRIAL"),
                "torre": oc.get("NOME_TORRE"),
                "mineradora": oc.get("MINERADORA"),
                "pid": oc.get("PID"),
                "cpu_pct": oc.get("CPU_PCT"),
                "ram_pct": oc.get("RAM_PCT"),
                "ram_mb": oc.get("RAM_MB"),
                "nivel": oc["NIVEL"],
            })

    consolidados = []
    for item in por_processo.values():
        item["ids_pcs_afetados"] = sorted(item["ids_pcs_afetados"])
        item["ids_torres_afetadas"] = sorted(item["ids_torres_afetadas"])
        item["ids_mineradoras_afetadas"] = sorted(item["ids_mineradoras_afetadas"])
        item["pcs_afetados"] = len(item["pcs_afetados"])
        item["torres_afetadas"] = len(item["torres_afetadas"])
        item["mineradoras_afetadas"] = sorted(item["mineradoras_afetadas"])

        if item.get("nivel_atual") in ("Crítico", "Atenção"):
            if PRIORIDADE.get(item.get("nivel"), 0) < PRIORIDADE.get(item["nivel_atual"], 0):
                item["nivel"] = item["nivel_atual"]
                item["cor"] = CORES.get(item["nivel"])
        elif item.get("nivel_atual") == "Normal":
            item["nivel"] = "Normal"
            item["cor"] = CORES.get("Normal")
            item["primeira_ocorrencia_alerta"] = None
            item["alerta_referencia"] = None

        item["alertas"] = sorted(
            item["alertas"], key=lambda a: a["data_hora"], reverse=True
        )[:20]
        consolidados.append(item)

    consolidados.sort(
        key=lambda p: (
            -PRIORIDADE.get(p["nivel"], 0),
            -(p["pico_cpu_pct"] or 0),
            -(p["pico_ram_pct"] or 0),
            p["processo"].lower(),
        )
    )
    return consolidados


def gerar_historico_processos_unificado(processos, limites):
    """Historico comum: colunas originais + campos calculados das duas dashboards."""
    historico = []
    for p in processos:
        id_pc = p.get("ID_PC_INDUSTRIAL")
        limites_do_pc = limites_pc(limites, id_pc) if id_pc is not None else limites_pc(limites, None)
        nivel_cpu = classificar_nivel(p.get("PROC_CPU_GLOBAL_PCT"), limites_do_pc["CPU"])
        nivel_ram = classificar_nivel(p.get("PROC_RAM_PCT"), limites_do_pc["RAM"])
        nivel = pior_nivel([
            nivel for nivel in (nivel_cpu, nivel_ram) if nivel in PRIORIDADE
        ])

        item = dict(p)
        item.update({
            "DATA_HORA": p.get("DATA_HORA") or "",
            "DATA": p.get("DATA"),
            "HORA": p.get("HORA"),
            "RODADA": p.get("RODADA"),
            "ID_PC_INDUSTRIAL": id_pc,
            "PC_INDUSTRIAL": p.get("PC_INDUSTRIAL"),
            "ID_TORRE": p.get("ID_TORRE"),
            "CODIGO_TORRE": p.get("CODIGO_TORRE"),
            "NOME_TORRE": p.get("NOME_TORRE"),
            "ID_MINERADORA": p.get("ID_MINERADORA"),
            "MINERADORA": p.get("MINERADORA"),
            "PID": p.get("PID"),
            "PROCESSO": p.get("PROCESSO"),
            "PROC_CPU_ABSOLUTA_PCT": p.get("PROC_CPU_ABSOLUTA_PCT"),
            "PROC_CPU_GLOBAL_PCT": p.get("PROC_CPU_GLOBAL_PCT"),
            "PROC_RAM_PCT": p.get("PROC_RAM_PCT"),
            "PROC_RAM_MB": p.get("PROC_RAM_MB"),
            "NIVEL_CPU": nivel_cpu,
            "NIVEL_RAM": nivel_ram,
            "NIVEL": nivel,
            "COR": CORES.get(nivel),
        })
        historico.append(item)

    return sorted(historico, key=lambda r: str(r.get("DATA_HORA") or ""))


def gerar_resumo(processos_consolidados, total_monitorados):
    criticos = sum(1 for p in processos_consolidados if p["nivel"] == "Crítico")
    atencao = sum(1 for p in processos_consolidados if p["nivel"] == "Atenção")
    normais = sum(1 for p in processos_consolidados if p["nivel"] == "Normal")
    if total_monitorados < len(processos_consolidados):
        total_monitorados = len(processos_consolidados)
    normais = max(total_monitorados - criticos - atencao, normais)

    return {
        "processos_monitorados": total_monitorados,
        "processos_com_alertas": criticos + atencao,
        "criticos": criticos,
        "atencao": atencao,
        "normais": normais,
    }


def gerar_processos_que_exigem_atencao(processos_consolidados):
    itens = []
    for p in processos_consolidados:
        if p["nivel"] not in ("Crítico", "Atenção"):
            continue
        ref = p.get("alerta_referencia") or {}
        itens.append({
            "processo": p["processo"],
            "nivel": p["nivel"],
            "nivel_atual": p.get("nivel_atual"),
            "cor": p["cor"],
            "componente": ref.get("componente"),
            "valor_componente": ref.get("valor_componente"),
            "pico_cpu_pct": p["pico_cpu_pct"],
            "pico_ram_pct": p["pico_ram_pct"],
            "pico_ram_mb": p["pico_ram_mb"],
            "ocorrencias": p["ocorrencias"],
            "pcs_afetados": p["pcs_afetados"],
            "torres_afetadas": p["torres_afetadas"],
            "primeira_ocorrencia": p.get("primeira_ocorrencia_alerta"),
            "ultima_ocorrencia": p["ultima_ocorrencia"],
            "torre": ref.get("torre"),
            "id_torre": ref.get("id_torre"),
            "codigo_torre": ref.get("codigo_torre"),
            "pc_industrial": ref.get("pc"),
            "mineradora": ref.get("mineradora"),
            "ultima_captura_torre": {
                "data": ref.get("data"),
                "hora": ref.get("hora"),
                "data_hora": ref.get("data_hora"),
                "cpu_pct": ref.get("cpu_pct"),
                "ram_pct": ref.get("ram_pct"),
                "ram_mb": ref.get("ram_mb"),
            },
        })
    return itens


def gerar_status_pcs(processos, limites):
    por_pc = defaultdict(list)
    for p in processos:
        if p.get("DATA_HORA"):
            por_pc[p["ID_PC_INDUSTRIAL"]].append(p)

    status = []
    for id_pc, itens in sorted(por_pc.items()):
        itens.sort(key=lambda item: item["DATA_HORA"])
        base = itens[-1]
        limites_do_pc = limites_pc(limites, id_pc)
        niveis = []
        for oc in itens:
            for componente, configuracao in COMPONENTES_PROCESSO.items():
                nivel = classificar_nivel(oc.get(configuracao["coluna"]), limites_do_pc[componente])
                if nivel in PRIORIDADE:
                    niveis.append(nivel)
        nivel_pc = pior_nivel(niveis)

        status.append({
            "ID_PC_INDUSTRIAL": id_pc,
            "PC_INDUSTRIAL": base.get("PC_INDUSTRIAL"),
            "ID_TORRE": base.get("ID_TORRE"),
            "CODIGO_TORRE": base.get("CODIGO_TORRE"),
            "NOME_TORRE": base.get("NOME_TORRE"),
            "ID_MINERADORA": base.get("ID_MINERADORA"),
            "MINERADORA": base.get("MINERADORA"),
            "STATUS_PC": nivel_pc,
            "COR": CORES.get(nivel_pc),
            "OBSERVACAO": None,
            "TOTAL_REGISTROS_PROCESSO": len(itens),
            "DATA_ULTIMA_CAPTURA": base.get("DATA"),
            "HORA_ULTIMA_CAPTURA": base.get("HORA"),
            "DATA_HORA_ULTIMA_CAPTURA": base.get("DATA_HORA"),
        })
    return status


def construir_saida_processos(processos, limites):
    """Monta processos_atencao.json e o historico comum."""
    ocorrencias = avaliar_processos(processos, limites)
    consolidados = consolidar_processos(ocorrencias)
    historico = gerar_historico_processos_unificado(processos, limites)

    nomes_distintos = {
        str(p.get("PROCESSO") or "").strip().lower()
        for p in processos
        if str(p.get("PROCESSO") or "").strip()
    }
    resumo = gerar_resumo(consolidados, total_monitorados=len(nomes_distintos))
    processos_atencao = gerar_processos_que_exigem_atencao(consolidados)
    status_pcs = gerar_status_pcs(ocorrencias, limites)

    pcs_com_atencao = sum(
        1 for s in status_pcs if s["STATUS_PC"] in ("Crítico", "Atenção")
    )
    pcs_criticos = sum(1 for s in status_pcs if s["STATUS_PC"] == "Crítico")
    pcs_atencao = sum(1 for s in status_pcs if s["STATUS_PC"] == "Atenção")

    saida_principal = {
        "atualizado_em": registrar_tempo(),
        "resumo": resumo,
        "kpis": {
            "pcs_que_exigem_atencao": pcs_com_atencao,
            "pcs_criticos": pcs_criticos,
            "pcs_atencao": pcs_atencao,
            "total_pcs_monitorados": len(status_pcs),
            "processos_monitorados": resumo["processos_monitorados"],
            "processos_criticos": resumo["criticos"],
            "processos_atencao": resumo["atencao"],
            "processos_normais": resumo["normais"],
        },
        "processos": [
            {
                "processo": p["processo"],
                "nivel": p["nivel"],
                "nivel_atual": p.get("nivel_atual"),
                "cor": p["cor"],
                "ocorrencias": p["ocorrencias"],
                "pcs_afetados": p["pcs_afetados"],
                "torres_afetadas": p["torres_afetadas"],
                "pico_cpu_pct": p["pico_cpu_pct"],
                "pico_ram_pct": p["pico_ram_pct"],
                "pico_ram_mb": p["pico_ram_mb"],
                "primeira_ocorrencia": p.get("primeira_ocorrencia_alerta"),
                "ultima_ocorrencia": p["ultima_ocorrencia"],
                "ids_pcs_afetados": p.get("ids_pcs_afetados", []),
                "ids_torres_afetadas": p.get("ids_torres_afetadas", []),
                "ids_mineradoras_afetadas": p.get("ids_mineradoras_afetadas", []),
                "mineradoras_afetadas": p.get("mineradoras_afetadas", []),
            }
            for p in consolidados
        ],
        "processos_que_exigem_atencao": processos_atencao,
        "status_pcs": status_pcs,
    }

    return saida_principal, historico


# ---------------------------------------------------------------------------
# DUDA — Panorama operacional, tendencias e previsao em ate 15 dias
# ---------------------------------------------------------------------------

COMPONENTES_PANORAMA = ("CPU", "RAM", "DISCO")
CAMPOS_CAPTURA_PANORAMA = {
    "CPU": "CPU_TOTAL_PCT",
    "RAM": "RAM_TOTAL_PCT",
    "DISCO": "DISCO_TOTAL_PCT",
}

COLUNAS_COMPONENTES = [
    "ID_TORRE", "NOME_TORRE", "ID_PC", "PC_INDUSTRIAL", "MINERADORA",
    "COMPONENTE", "LIMITE_ATENCAO_PCT", "LIMITE_CRITICO_PCT",
    "ULTIMO_CONSUMO_PCT", "DATA_HORA_ULTIMA_LEITURA", "STATUS_ATUAL",
    "MEDIA_ATUAL_PCT", "MEDIA_4_SEMANAS_PCT", "VARIACAO_PP",
    "CRESCIMENTO_PREOCUPANTE", "SOB_PRESSAO", "DADOS_SUFICIENTES",
    "TENDENCIA_PP_SEMANA", "PREVISAO_ATENCAO_15D", "PREVISAO_CRITICO_15D",
    "DIAS_ATE_ATENCAO", "DIAS_ATE_CRITICO", "DIAS_EXIBICAO_ATENCAO",
    "DIAS_EXIBICAO_CRITICO", "SITUACAO_PREVISAO", "PRIORIDADE", "EXIBIR_TABELA",
]
COLUNAS_TORRES = [
    "ID_TORRE", "NOME_TORRE", "ID_PC", "PC_INDUSTRIAL", "MINERADORA",
    "MONITORAMENTO_ATIVO", "STATUS_GERAL", "ULTIMA_ATUALIZACAO",
    "DADOS_SUFICIENTES", "CRESCIMENTO_PREOCUPANTE", "SOB_PRESSAO",
    "PREVISAO_ATENCAO_15D", "PREVISAO_CRITICO_15D", "PREVISAO_ALERTA_15D",
    "NIVEL_PREVISTO", "PRIORIDADE_TORRE",
]

CAMPOS_BOOLEANOS = {
    "CRESCIMENTO_PREOCUPANTE", "SOB_PRESSAO", "DADOS_SUFICIENTES",
    "PREVISAO_ATENCAO_15D", "PREVISAO_CRITICO_15D", "PREVISAO_ALERTA_15D",
    "EXIBIR_TABELA", "MONITORAMENTO_ATIVO",
}
CAMPOS_INTEIROS = {
    "ID_TORRE", "ID_PC", "PRIORIDADE",
    "PRIORIDADE_TORRE", "DIAS_EXIBICAO_ATENCAO", "DIAS_EXIBICAO_CRITICO",
}
CAMPOS_DECIMAIS = {
    "LIMITE_ATENCAO_PCT", "LIMITE_CRITICO_PCT",
    "ULTIMO_CONSUMO_PCT", "MEDIA_ATUAL_PCT", "MEDIA_4_SEMANAS_PCT",
    "VARIACAO_PP", "TENDENCIA_PP_SEMANA", "DIAS_ATE_ATENCAO",
    "DIAS_ATE_CRITICO",
}


def montar_configuracoes_panorama(pcs_registros, limites_registros):
    """Monta o cadastro/limites que o panorama espera, validando como o original."""
    pcs = {}
    por_id = {}

    for item in pcs_registros:
        hostname = str(item.get("hostname") or "").strip()
        if not hostname:
            raise ValueError("PC Industrial cadastrado no MySQL sem hostname.")
        chave = hostname.upper()
        if chave in pcs:
            continue
        pcs[chave] = {
            "ID_PC": item["id_pc_industrial"],
            "PC_INDUSTRIAL": hostname,
            "ID_TORRE": item["fk_torre"],
            "NOME_TORRE": item["nome_torre"],
            "MINERADORA": item.get("mineradora"),
            "MONITORAMENTO_ATIVO": int(item.get("monitoramento_ativo") or 0),
            "LIMITES": {},
        }
        por_id[item["id_pc_industrial"]] = chave

    for item in limites_registros:
        hostname = por_id.get(item.get("fk_pc_industrial"))
        if hostname is None:
            continue
        componente = identificar_componente(item.get("componente"))
        if componente is None:
            continue
        atencao = numero_exato(item.get("atencao"))
        critico = numero_exato(item.get("critico"))
        if atencao is None or critico is None:
            raise ValueError(
                f"Limites não cadastrados para {hostname}/{componente}."
            )
        if not (0 <= atencao < critico <= 100):
            raise ValueError(
                f"Limites inválidos no MySQL para {hostname}/{componente}: "
                f"atenção={atencao}, crítico={critico}."
            )
        if componente in pcs[hostname]["LIMITES"]:
            raise ValueError(f"Componente duplicado para {hostname}/{componente}.")
        pcs[hostname]["LIMITES"][componente] = (atencao, critico)

    return pcs


def converter_data_hora(registro):
    iso = (registro.get("DATA_HORA_ISO") or "").strip()
    if iso:
        try:
            dt = datetime.fromisoformat(iso.replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                dt = dt.astimezone().replace(tzinfo=None)
            return dt
        except ValueError:
            pass
    bruto = (
        (registro.get("DATA") or "").strip()
        + " "
        + (registro.get("HORA") or "").strip()
    )
    for formato in ("%d/%m/%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(bruto, formato)
        except ValueError:
            pass
    return None


def ler_percentual(valor):
    if valor is None or str(valor).strip().upper() in ("", "NA", "N/A", "NULL"):
        return None
    try:
        resultado = float(str(valor).replace(",", "."))
    except ValueError:
        return None
    return resultado if math.isfinite(resultado) and 0 <= resultado <= 100 else None


def inicio_semana(data):
    if isinstance(data, datetime):
        data = data.date()
    return data - timedelta(days=data.weekday())


def fmt_num(valor):
    return "" if valor is None else f"{valor:.2f}"


def fmt_flag(valor):
    if valor is None:
        return ""
    return 1 if valor else 0


def classificar_panorama(valor, limite_atencao, limite_critico):
    if valor is None or limite_atencao is None or limite_critico is None:
        return "SEM_DADOS"
    if valor >= limite_critico:
        return "CRITICO"
    if valor >= limite_atencao:
        return "ATENCAO"
    return "NORMAL"


def regressao_inclinacao(medias):
    """Quatro medias equidistantes; retorna inclinacao em p.p./semana."""
    if len(medias) != 4 or any(media is None for media in medias):
        return None
    centro = statistics.mean(medias)
    return sum((x - 1.5) * (y - centro) for x, y in enumerate(medias)) / 5


def dias_ate_limite(ultima, limite, inclinacao):
    """So informa futuro cruzamento do limite ainda nao atingido."""
    if ultima is None or inclinacao is None or inclinacao <= 0 or ultima >= limite:
        return None
    dias = (limite - ultima) * 7 / inclinacao
    return dias if 0 < dias <= 15 else None


def avaliar_pressao(medias, limite, semana_alvo):
    """3 de 4 semanas com media >= atencao - 10 p.p.; sem imputar ausencias."""
    anteriores = [
        medias.get(semana_alvo - timedelta(weeks=i)) for i in (3, 2, 1, 0)
    ]
    if any(valor is None for valor in anteriores):
        return None
    return sum(valor >= limite - 10 for valor in anteriores) >= 3


def agregar_flags(flags):
    if any(valor is True for valor in flags):
        return True
    if any(valor is None for valor in flags):
        return None
    return False


def carregar_leituras_panorama(arquivos, pcs, referencia):
    """Le hardware da silver (lista de (nome, texto)) e calcula medias semanais."""
    if not arquivos:
        raise FileNotFoundError(
            f"Nenhum arquivo de hardware em {PASTA_SILVER}. "
            "Execute a limpeza antes do tratamento."
        )

    primeira_semana = inicio_semana(referencia) - timedelta(weeks=4)
    valores = defaultdict(lambda: [0.0, 0])
    ultimas = {}
    vistos = set()
    ignorados = 0
    duplicados = 0
    lidos = 0

    for nome, texto in arquivos:
        leitor = csv.DictReader(
            io.StringIO(texto.lstrip("\ufeff")), delimiter=";"
        )
        colunas = {col.strip() for col in (leitor.fieldnames or []) if col}
        obrigatorias = {
            "PC_INDUSTRIAL", "DATA", "HORA", *CAMPOS_CAPTURA_PANORAMA.values()
        }
        if not obrigatorias.issubset(colunas):
            raise ValueError(
                f"Cabeçalho incompatível em {nome}: "
                f"faltam {', '.join(sorted(obrigatorias - colunas))}."
            )
        for registro in leitor:
            lidos += 1
            if None in registro:
                ignorados += 1
                continue
            registro = {
                str(k).strip(): str(v or "").strip()
                for k, v in registro.items()
            }
            host = registro["PC_INDUSTRIAL"].upper()
            if not host:
                ignorados += 1
                continue
            if host not in pcs:
                raise ValueError(
                    f"PC '{host}' encontrado na Prata, mas NÃO cadastrado no MySQL. "
                    "O tratamento foi interrompido sem atualizar a Ouro."
                )
            if not pcs[host]["MONITORAMENTO_ATIVO"]:
                continue
            dt = converter_data_hora(registro)
            if dt is None or dt > referencia:
                ignorados += 1
                continue
            chave = (
                host, dt, registro.get("RODADA", ""),
                *(registro.get(CAMPOS_CAPTURA_PANORAMA[comp], "") for comp in COMPONENTES_PANORAMA),
            )
            if chave in vistos:
                duplicados += 1
                continue
            vistos.add(chave)
            for componente, coluna in CAMPOS_CAPTURA_PANORAMA.items():
                if componente not in pcs[host]["LIMITES"]:
                    continue
                valor = ler_percentual(registro[coluna])
                if valor is None:
                    continue
                identidade = (host, componente)
                if identidade not in ultimas or dt >= ultimas[identidade][0]:
                    ultimas[identidade] = (dt, valor)
                semana = inicio_semana(dt)
                if primeira_semana <= semana <= inicio_semana(referencia):
                    valores[(host, componente, semana)][0] += valor
                    valores[(host, componente, semana)][1] += 1

    medias = {
        chave: soma / qtd
        for chave, (soma, qtd) in valores.items() if qtd
    }
    print(
        f"Prata: {len(arquivos)} arquivo(s); {lidos} registros; "
        f"{duplicados} duplicados; {ignorados} ignorados."
    )
    return medias, ultimas


def calcular_analises_panorama(pcs, medias, ultimas, referencia):
    semana_atual = inicio_semana(referencia)
    semanas_hist = [semana_atual - timedelta(weeks=i) for i in range(4, -1, -1)]

    linhas_componentes = []
    linhas_torres = []

    for host, pc in sorted(pcs.items(), key=lambda el: (el[1]["ID_TORRE"], el[0])):
        if not pc["MONITORAMENTO_ATIVO"]:
            continue
        basico = {
            "ID_TORRE": pc["ID_TORRE"],
            "NOME_TORRE": pc["NOME_TORRE"],
            "ID_PC": pc["ID_PC"],
            "PC_INDUSTRIAL": pc["PC_INDUSTRIAL"],
            "MINERADORA": pc["MINERADORA"],
        }
        por_componente = []
        for componente in COMPONENTES_PANORAMA:
            if componente not in pc["LIMITES"]:
                continue
            atencao, critico = pc["LIMITES"][componente]
            semana_para_media = {
                semana: medias.get((host, componente, semana))
                for semana in semanas_hist
            }
            anterior = [
                semana_para_media[semana_atual - timedelta(weeks=i)]
                for i in (4, 3, 2, 1)
            ]
            suficiente = all(valor is not None for valor in anterior)
            media_4 = statistics.mean(anterior) if suficiente else None
            media_atual = semana_para_media[semana_atual]
            delta = (
                (media_atual - media_4)
                if suficiente and media_atual is not None
                else None
            )
            crescimento = (
                (delta >= 10 and media_atual >= atencao - 10)
                if delta is not None else None
            )
            pressao = avaliar_pressao(semana_para_media, atencao, semana_atual)
            ultima = ultimas.get((host, componente))
            consumo = ultima[1] if ultima else None
            instante = ultima[0] if ultima else None
            status = classificar_panorama(consumo, atencao, critico)

            inclinacao = regressao_inclinacao(anterior) if suficiente else None
            dias_atencao = dias_ate_limite(consumo, atencao, inclinacao)
            dias_critico = dias_ate_limite(consumo, critico, inclinacao)
            prev_atencao = dias_atencao is not None
            prev_critico = dias_critico is not None

            if status == "CRITICO":
                situacao_prev = "JA_CRITICO"
            elif consumo is None or not suficiente:
                situacao_prev = "PREVISAO_INDISPONIVEL"
            elif prev_critico:
                situacao_prev = "CRITICO_PREVISTO"
            elif prev_atencao:
                situacao_prev = "ATENCAO_PREVISTA"
            else:
                situacao_prev = "SEM_RISCO_PREVISTO"

            if status == "CRITICO":
                prioridade = 1
            elif status == "ATENCAO":
                prioridade = 2
            elif prev_critico:
                prioridade = 3
            elif prev_atencao:
                prioridade = 4
            elif crescimento is True or pressao is True:
                prioridade = 5
            else:
                prioridade = ""

            linha = {
                **basico,
                "COMPONENTE": componente,
                "LIMITE_ATENCAO_PCT": fmt_num(atencao),
                "LIMITE_CRITICO_PCT": fmt_num(critico),
                "ULTIMO_CONSUMO_PCT": fmt_num(consumo),
                "DATA_HORA_ULTIMA_LEITURA": instante.isoformat(sep=" ") if instante else "",
                "STATUS_ATUAL": status,
                "MEDIA_ATUAL_PCT": fmt_num(media_atual),
                "MEDIA_4_SEMANAS_PCT": fmt_num(media_4),
                "VARIACAO_PP": fmt_num(delta),
                "CRESCIMENTO_PREOCUPANTE": fmt_flag(crescimento),
                "SOB_PRESSAO": fmt_flag(pressao),
                "DADOS_SUFICIENTES": fmt_flag(suficiente),
                "TENDENCIA_PP_SEMANA": fmt_num(inclinacao),
                "PREVISAO_ATENCAO_15D": fmt_flag(prev_atencao),
                "PREVISAO_CRITICO_15D": fmt_flag(prev_critico),
                "DIAS_ATE_ATENCAO": fmt_num(dias_atencao),
                "DIAS_ATE_CRITICO": fmt_num(dias_critico),
                "DIAS_EXIBICAO_ATENCAO": math.ceil(dias_atencao) if prev_atencao else "",
                "DIAS_EXIBICAO_CRITICO": math.ceil(dias_critico) if prev_critico else "",
                "SITUACAO_PREVISAO": situacao_prev,
                "PRIORIDADE": prioridade,
                "EXIBIR_TABELA": fmt_flag(prioridade != ""),
            }
            por_componente.append((
                componente, linha, instante, suficiente, crescimento, pressao,
                prev_atencao, prev_critico,
            ))
            linhas_componentes.append(linha)

        statuses = [item[1]["STATUS_ATUAL"] for item in por_componente]
        if "CRITICO" in statuses:
            status_torre = "CRITICO"
        elif "ATENCAO" in statuses:
            status_torre = "ATENCAO"
        elif not statuses or "SEM_DADOS" in statuses or len(statuses) < 3:
            status_torre = "SEM_DADOS"
        else:
            status_torre = "NORMAL"

        suficiencia_torre = (
            len(por_componente) == 3 and all(item[3] for item in por_componente)
        )
        crescimento_torre = agregar_flags([item[4] for item in por_componente])
        pressao_torre = agregar_flags([item[5] for item in por_componente])
        previsto_atencao = any(item[6] for item in por_componente)
        previsto_critico = any(item[7] for item in por_componente)
        ultima_torre = max(
            (item[2] for item in por_componente if item[2] is not None),
            default=None,
        )
        prioridades = [
            item[1]["PRIORIDADE"]
            for item in por_componente
            if item[1]["PRIORIDADE"] != ""
        ]
        linhas_torres.append({
            **basico,
            "MONITORAMENTO_ATIVO": 1,
            "STATUS_GERAL": status_torre,
            "ULTIMA_ATUALIZACAO": ultima_torre.isoformat(sep=" ") if ultima_torre else "",
            "DADOS_SUFICIENTES": fmt_flag(suficiencia_torre),
            "CRESCIMENTO_PREOCUPANTE": fmt_flag(crescimento_torre),
            "SOB_PRESSAO": fmt_flag(pressao_torre),
            "PREVISAO_ATENCAO_15D": fmt_flag(previsto_atencao),
            "PREVISAO_CRITICO_15D": fmt_flag(previsto_critico),
            "PREVISAO_ALERTA_15D": fmt_flag(previsto_atencao or previsto_critico),
            "NIVEL_PREVISTO": (
                "CRITICO" if previsto_critico else "ATENCAO" if previsto_atencao else ""
            ),
            "PRIORIDADE_TORRE": min(prioridades) if prioridades else "",
        })

    linhas_componentes.sort(key=lambda l: (
        int(l["PRIORIDADE"]) if l["PRIORIDADE"] != "" else 99,
        (
            float(l["DIAS_ATE_CRITICO"] or l["DIAS_ATE_ATENCAO"] or "9999")
            if str(l["PRIORIDADE"]) in ("3", "4")
            else -float(l["ULTIMO_CONSUMO_PCT"] or 0)
        ),
        str(l["NOME_TORRE"]),
        str(l["COMPONENTE"]),
    ))

    return {
        "PANORAMA_ANALISE_COMPONENTES.json": (COLUNAS_COMPONENTES, linhas_componentes),
        "PANORAMA_TORRES.json": (COLUNAS_TORRES, linhas_torres),
    }


def registro_para_json(registro, colunas):
    saida = {}
    for coluna in colunas:
        valor = registro.get(coluna)
        if valor is None or valor == "":
            saida[coluna] = None
        elif coluna in CAMPOS_BOOLEANOS:
            saida[coluna] = bool(int(valor))
        elif coluna in CAMPOS_INTEIROS:
            saida[coluna] = int(valor)
        elif coluna in CAMPOS_DECIMAIS:
            saida[coluna] = float(valor)
        else:
            saida[coluna] = valor
    return saida


def gravar_panorama(saidas, cliente=None, bucket=None):
    """Grava os dois JSONs tipados; preserva os anteriores em caso de falha."""
    dados = {
        nome: [registro_para_json(registro, colunas) for registro in linhas]
        for nome, (colunas, linhas) in saidas.items()
    }

    # Na Lambda, publica diretamente no S3; o diretorio do codigo e somente leitura.
    if cliente is not None and bucket:
        for nome, registros in dados.items():
            gravar_saida_flat(nome, registros, cliente, bucket)
        return dados

    os.makedirs(PASTA_OURO, exist_ok=True)
    temporarios = {}
    try:
        for nome, registros in dados.items():
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=PASTA_OURO,
                prefix="panorama_tmp_", suffix=".json", delete=False,
            ) as arquivo:
                temporarios[nome] = Path(arquivo.name)
                json.dump(
                    registros, arquivo, ensure_ascii=False, indent=2,
                    allow_nan=False,
                )
                arquivo.write("\n")
        for nome, temporario in temporarios.items():
            os.replace(temporario, Path(PASTA_OURO) / nome)
            print(f"Gerado: ouro/{nome} ({len(dados[nome])} registros)")

        for nome_antigo in (
            "PANORAMA_HISTORICO_SEMANAL.json",
            "PANORAMA_EVOLUCAO_SEMANAL.json",
        ):
            arquivo_antigo = Path(PASTA_OURO) / nome_antigo
            if arquivo_antigo.is_file():
                try:
                    arquivo_antigo.unlink()
                    print(f"Removido JSON antigo: ouro/{nome_antigo}")
                except OSError as erro:
                    print(f"AVISO: não foi possível excluir {nome_antigo}: {erro}")
    finally:
        for temporario in temporarios.values():
            if temporario.exists():
                temporario.unlink()

    if cliente is not None and bucket:
        for nome, registros in dados.items():
            cliente.put_object(
                Bucket=bucket,
                Key=f"gold/{nome}",
                Body=json_para_bytes(registros),
                ContentType="application/json",
            )
            print(f"silver -> gold: gold/{nome}")

    return dados


def construir_saidas_panorama(pcs_registros, limites_registros, arquivos, referencia):
    pcs = montar_configuracoes_panorama(pcs_registros, limites_registros)
    medias, ultimas = carregar_leituras_panorama(arquivos, pcs, referencia)
    return calcular_analises_panorama(pcs, medias, ultimas, referencia)


# ---------------------------------------------------------------------------
# ARTHUR — Dashboard gerencial, saude, status e alertas
# ---------------------------------------------------------------------------

def configurar_inteiro(nome, padrao):
    try:
        return int(os.getenv(nome, str(padrao)))
    except (TypeError, ValueError):
        return padrao


def adicionar_dados_pc(registro, pc):
    registro.update({
        "ID_PC_INDUSTRIAL": pc["id_pc_industrial"],
        "ID_TORRE": pc["fk_torre"],
        "CODIGO_TORRE": pc.get("codigo_torre"),
        "NOME_TORRE": pc.get("nome_torre"),
        "ID_MINERADORA": pc.get("fk_mineradora"),
        "MINERADORA": pc.get("mineradora"),
    })


def enriquecer_hardware(registros, mapa_pcs, ignorados):
    for registro in registros:
        hostname = str(registro.get("PC_INDUSTRIAL") or "").strip()
        pc = mapa_pcs.get(hostname)
        if pc is None:
            ignorados.add(hostname)
            continue
        try:
            instante = parse_data_hora_csv(registro["DATA"], registro["HORA"])
        except (KeyError, ValueError):
            continue

        registro["DATA_HORA"] = instante.isoformat(timespec="seconds")
        adicionar_dados_pc(registro, pc)
        for configuracao in COMPONENTES.values():
            campo = configuracao["coluna"]
            registro[campo] = numero_exato(registro.get(campo))
        yield registro


def atualizar_top_processos(processo, ultimas_capturas, rankings):
    id_pc = processo["ID_PC_INDUSTRIAL"]
    captura = (
        parse_data_hora_csv(processo["DATA"], processo["HORA"]),
        int(processo["RODADA"]),
    )
    ultima = ultimas_capturas.get(id_pc)
    if ultima is not None and captura < ultima:
        return
    if ultima is None or captura > ultima:
        ultimas_capturas[id_pc] = captura
        rankings[id_pc] = []

    ranking = rankings[id_pc]
    ram = processo.get("PROC_RAM_MB") or 0
    if len(ranking) == 5 and ram <= (ranking[-1].get("PROC_RAM_MB") or 0):
        return
    ranking.append(processo)
    ranking.sort(key=lambda item: item.get("PROC_RAM_MB") or 0, reverse=True)
    del ranking[5:]


def formatar_top_processos(rankings):
    resultados = []
    for ranking in rankings.values():
        for processo in ranking:
            resultados.append({
                "ID_PC_INDUSTRIAL": processo["ID_PC_INDUSTRIAL"],
                "PC_INDUSTRIAL": processo["PC_INDUSTRIAL"],
                "MINERADORA": processo.get("MINERADORA"),
                "RODADA": processo.get("RODADA"),
                "DATA_HORA": f"{processo['DATA']} {processo['HORA']}",
                "PID": processo.get("PID"),
                "PROCESSO": processo.get("PROCESSO"),
                "CPU_PCT": processo.get("PROC_CPU_GLOBAL_PCT"),
                "RAM_MB": processo.get("PROC_RAM_MB"),
            })
    return resultados


def emitir_alerta(
    alertas, vistos, mapa_pcs, leituras, indice, componente, limite, tipo, janela
):
    leitura = leituras[indice]
    chave = (
        leitura["ID_PC_INDUSTRIAL"],
        componente,
        tipo,
        leitura["DATA_HORA"],
    )
    if chave in vistos:
        return
    vistos.add(chave)
    coluna = COMPONENTES[componente]["coluna"]
    janela_leituras = leituras[max(0, indice - janela + 1):indice + 1]
    pc = mapa_pcs.get(leitura["PC_INDUSTRIAL"], {})

    alertas.append({
        "ID_ALERTA": hashlib.sha1(
            "|".join(map(str, chave)).encode()
        ).hexdigest()[:12],
        "CONFIRMADA_EM": leitura["DATA_HORA"],
        "DATA": leitura.get("DATA"),
        "HORA": leitura.get("HORA"),
        "ID_PC_INDUSTRIAL": leitura["ID_PC_INDUSTRIAL"],
        "PC_INDUSTRIAL": leitura["PC_INDUSTRIAL"],
        "ID_TORRE": leitura.get("ID_TORRE"),
        "CODIGO_TORRE": leitura.get("CODIGO_TORRE"),
        "NOME_TORRE": leitura.get("NOME_TORRE"),
        "ID_MINERADORA": leitura.get("ID_MINERADORA"),
        "MINERADORA": leitura.get("MINERADORA"),
        "COMPONENTE": componente,
        "TIPO_ALERTA": tipo,
        "VALOR": leitura.get(coluna),
        "VALORES_JANELA": [item.get(coluna) for item in janela_leituras],
        "LIMITE_ATENCAO": limite["atencao"],
        "LIMITE_CRITICO": limite["critico"],
        "PRIMEIRA_LEITURA": janela_leituras[0]["DATA_HORA"],
        "QUANTIDADE_LEITURAS": len(janela_leituras),
        "TORRE": pc.get("nome_torre"),
    })


def avaliar_alertas(por_pc, mapa_pcs, limites, janela, max_segundos):
    estados = {}
    alertas = []
    vistos = set()

    for id_pc, leituras in por_pc.items():
        for componente in componentes_configurados(limites, id_pc):
            chave = (id_pc, componente)
            limite = limites[chave]
            coluna = COMPONENTES[componente]["coluna"]
            ativo = "Normal"
            qtd_atencao = 0
            qtd_critico = 0
            ultima = None

            for indice, leitura in enumerate(leituras):
                atual = datetime.fromisoformat(leitura["DATA_HORA"])
                if ultima is not None and (atual - ultima).total_seconds() > max_segundos:
                    qtd_atencao = 0
                    qtd_critico = 0
                ultima = atual
                classificacao = classificar_nivel(leitura.get(coluna), limite)

                if classificacao == "Crítico":
                    qtd_critico += 1
                    qtd_atencao = 0
                    if qtd_critico >= janela and ativo != "Crítico":
                        emitir_alerta(
                            alertas, vistos, mapa_pcs, leituras, indice,
                            componente, limite, "Crítico", janela,
                        )
                        ativo = "Crítico"
                elif classificacao == "Atenção":
                    qtd_atencao += 1
                    qtd_critico = 0
                    if qtd_atencao >= janela:
                        if ativo == "Normal":
                            emitir_alerta(
                                alertas, vistos, mapa_pcs, leituras, indice,
                                componente, limite, "Atenção", janela,
                            )
                        ativo = "Atenção"
                else:
                    qtd_atencao = 0
                    qtd_critico = 0
                    if classificacao == "Normal":
                        ativo = "Normal"

            estados[chave] = ativo

    alertas.sort(key=lambda item: item["CONFIRMADA_EM"])
    return alertas, estados


def gerar_status(mapa_pcs, por_pc, estados, limites, agora, minutos_desatualizacao):
    status = []
    fuso = agora.tzinfo or datetime.now().astimezone().tzinfo
    tolerancia = timedelta(minutes=minutos_desatualizacao)

    for pc in sorted(mapa_pcs.values(), key=lambda item: item["id_pc_industrial"]):
        if not pc.get("monitoramento_ativo", 1):
            continue
        id_pc = pc["id_pc_industrial"]
        leituras = por_pc.get(id_pc, [])
        componentes = componentes_configurados(limites, id_pc)
        estado_atual = pior_estado(
            estados.get((id_pc, componente), "Normal")
            for componente in componentes
        )
        ultima = leituras[-1] if leituras else None
        observacao = None

        if ultima is None:
            estado_atual = "Desconhecido"
            observacao = "Aguardando dados"
        else:
            ultima_dt = datetime.fromisoformat(ultima["DATA_HORA"]).replace(tzinfo=fuso)
            if agora - ultima_dt > tolerancia:
                observacao = "Sem atualização recente"
                if estado_atual != "Crítico":
                    estado_atual = "Atenção"
            if not componentes:
                estado_atual = "Atenção"
                observacao = observacao or "Sem limites configurados"

        status.append({
            "ID_PC_INDUSTRIAL": id_pc,
            "PC_INDUSTRIAL": pc["hostname"],
            "ID_TORRE": pc["fk_torre"],
            "CODIGO_TORRE": pc.get("codigo_torre"),
            "NOME_TORRE": pc.get("nome_torre"),
            "ID_MINERADORA": pc.get("fk_mineradora"),
            "MINERADORA": pc.get("mineradora"),
            "STATUS_PC": estado_atual,
            "OBSERVACAO": observacao,
            "DATA_ULTIMA_CAPTURA": ultima["DATA"] if ultima else None,
            "HORA_ULTIMA_CAPTURA": ultima["HORA"] if ultima else None,
            "DATA_HORA_ULTIMA_CAPTURA": ultima["DATA_HORA"] if ultima else None,
        })

    return status


def gerar_status_torres(status_pcs):
    por_torre = {}
    for item in status_pcs:
        id_torre = item["ID_TORRE"]
        torre = por_torre.setdefault(id_torre, {
            "ID_TORRE": id_torre,
            "CODIGO_TORRE": item["CODIGO_TORRE"],
            "NOME_TORRE": item["NOME_TORRE"],
            "ID_MINERADORA": item["ID_MINERADORA"],
            "MINERADORA": item["MINERADORA"],
            "STATUS_TORRE": "Desconhecido",
            "OBSERVACAO": "Aguardando dados",
            "PCS": [],
        })
        torre["PCS"].append(item["PC_INDUSTRIAL"])
        if PRIORIDADE[item["STATUS_PC"]] >= PRIORIDADE[torre["STATUS_TORRE"]]:
            torre["STATUS_TORRE"] = item["STATUS_PC"]
            torre["OBSERVACAO"] = item["OBSERVACAO"]
    return sorted(por_torre.values(), key=lambda item: item["ID_TORRE"])


def resumo_hardware(por_pc):
    resumos = []
    for id_pc, leituras in sorted(por_pc.items()):
        primeira = leituras[0]
        resumo = {
            "ID_PC_INDUSTRIAL": id_pc,
            "PC_INDUSTRIAL": primeira["PC_INDUSTRIAL"],
            "CODIGO_TORRE": primeira.get("CODIGO_TORRE"),
            "NOME_TORRE": primeira.get("NOME_TORRE"),
            "MINERADORA": primeira.get("MINERADORA"),
            "TOTAL_REGISTROS": len(leituras),
        }
        for componente, configuracao in COMPONENTES.items():
            campo = configuracao["coluna"]
            valores = [r[campo] for r in leituras if r[campo] is not None]
            resumo[f"{componente}_MEDIA_PCT"] = (
                round(sum(valores) / len(valores), 2) if valores else None
            )
            resumo[f"{componente}_MIN_PCT"] = (
                round(min(valores), 2) if valores else None
            )
            resumo[f"{componente}_MAX_PCT"] = (
                round(max(valores), 2) if valores else None
            )
        resumos.append(resumo)
    return resumos


def agregar_por_dia(alertas):
    grupos = defaultdict(int)
    for alerta in alertas:
        chave = (
            alerta.get("DATA") or alerta["CONFIRMADA_EM"][:10],
            alerta["ID_MINERADORA"],
            alerta["MINERADORA"],
            alerta["COMPONENTE"],
            alerta["TIPO_ALERTA"],
        )
        grupos[chave] += 1
    return [
        {
            "DATA": chave[0],
            "ID_MINERADORA": chave[1],
            "MINERADORA": chave[2],
            "COMPONENTE": chave[3],
            "TIPO_ALERTA": chave[4],
            "QUANTIDADE": quantidade,
        }
        for chave, quantidade in sorted(grupos.items())
    ]


def gerar_saude_mineradoras(status_torres, alertas, agora):
    por_mineradora = defaultdict(list)
    for torre in status_torres:
        chave = (torre["ID_MINERADORA"], torre["MINERADORA"])
        por_mineradora[chave].append(torre)

    hoje = agora.strftime("%d/%m/%Y")
    ontem = (agora - timedelta(days=1)).strftime("%d/%m/%Y")
    componentes_por_mineradora = defaultdict(lambda: defaultdict(int))
    alertas_por_data = defaultdict(int)

    for alerta in alertas:
        id_mineradora = alerta["ID_MINERADORA"]
        componentes_por_mineradora[id_mineradora][alerta["COMPONENTE"]] += 1
        alertas_por_data[(id_mineradora, alerta.get("DATA"))] += 1

    mineradoras = []
    for (id_mineradora, nome), torres in sorted(por_mineradora.items()):
        quantidades = {estado: 0 for estado in PRIORIDADE}
        for torre in torres:
            quantidades[torre["STATUS_TORRE"]] += 1

        alertas_hoje = alertas_por_data[(id_mineradora, hoje)]
        alertas_ontem = alertas_por_data[(id_mineradora, ontem)]
        variacao = (
            round((alertas_hoje - alertas_ontem) / alertas_ontem * 100, 1)
            if alertas_ontem else None
        )

        componentes = componentes_por_mineradora[id_mineradora]
        componente_top, qtd_top = max(
            componentes.items(), key=lambda item: item[1], default=(None, 0),
        )
        estado = pior_estado(torre["STATUS_TORRE"] for torre in torres)
        torre_ocorrencia = next(
            (
                torre for torre in torres
                if torre["STATUS_TORRE"] == estado
                and estado in ("Atenção", "Crítico")
            ),
            None,
        )
        sem_captura = quantidades["Desconhecido"]
        observacao = None

        if torre_ocorrencia:
            observacao = torre_ocorrencia.get("OBSERVACAO")
            nome_torre = (
                torre_ocorrencia.get("NOME_TORRE")
                or torre_ocorrencia.get("CODIGO_TORRE")
                or "torre"
            )
            acao = f"Analisar {nome_torre}"
        elif sem_captura:
            observacao = (
                "Aguardando dados"
                if estado == "Desconhecido"
                else f"{sem_captura} torre(s) sem captura"
            )
            acao = "Verificar captura das torres sem dados"
        else:
            acao = "Nenhuma ação necessária"

        mineradoras.append({
            "ID_MINERADORA": id_mineradora,
            "MINERADORA": nome,
            "ESTADO": estado,
            "TOTAL_TORRES": len(torres),
            "TORRES_NORMAIS": quantidades["Normal"],
            "TORRES_ATENCAO": quantidades["Atenção"],
            "TORRES_CRITICAS": quantidades["Crítico"],
            "TORRES_DESCONHECIDAS": sem_captura,
            "ALERTAS_HOJE": alertas_hoje,
            "ALERTAS_ONTEM": alertas_ontem,
            "VARIACAO_ALERTAS": variacao,
            "COMPONENTE_MAIS_ALERTA": componente_top,
            "COMPONENTE_MAIS_ALERTA_QTD": qtd_top,
            "OBSERVACAO": observacao,
            "ACAO": acao,
        })

    mineradoras.sort(
        key=lambda item: (
            -PRIORIDADE[item["ESTADO"]],
            -item["TORRES_CRITICAS"],
            item["MINERADORA"],
        )
    )
    return mineradoras


def gerar_resumo_gerencial(status_pcs, status_torres, mineradoras, alertas, agora):
    hoje = agora.strftime("%d/%m/%Y")
    ontem = (agora - timedelta(days=1)).strftime("%d/%m/%Y")
    quantidades = defaultdict(int)
    for torre in status_torres:
        quantidades[torre["STATUS_TORRE"]] += 1

    return {
        "ATUALIZADO_EM": registrar_tempo(),
        "TOTAL_PCS_MONITORADOS": len(status_pcs),
        "TOTAL_TORRES_MONITORADAS": len(status_torres),
        "TOTAL_MINERADORAS_MONITORADAS": len(mineradoras),
        "TORRES_NORMAIS": quantidades["Normal"],
        "TORRES_ATENCAO": quantidades["Atenção"],
        "TORRES_CRITICAS": quantidades["Crítico"],
        "TORRES_DESCONHECIDAS": quantidades["Desconhecido"],
        "MINERADORAS_CRITICAS": sum(
            item["ESTADO"] == "Crítico" for item in mineradoras
        ),
        "ALERTAS_HOJE": sum(a.get("DATA") == hoje for a in alertas),
        "ALERTAS_ONTEM": sum(a.get("DATA") == ontem for a in alertas),
        "ALERTAS_ATENCAO": sum(a["TIPO_ALERTA"] == "Atenção" for a in alertas),
        "ALERTAS_CRITICOS": sum(a["TIPO_ALERTA"] == "Crítico" for a in alertas),
    }


def construir_saidas_gerenciais(
    hardware, processos_destaque, mapa_pcs, limites, agora=None
):
    agora = agora or datetime.now().astimezone()
    por_pc = defaultdict(list)
    for registro in hardware:
        por_pc[registro["ID_PC_INDUSTRIAL"]].append(registro)
    for leituras in por_pc.values():
        leituras.sort(key=lambda item: item["DATA_HORA"])

    janela = configurar_inteiro("MONITORE_JANELA_ALERTA", 6)
    max_segundos = configurar_inteiro("MONITORE_JANELA_MAX_SEGUNDOS", 30)
    minutos_desatualizacao = configurar_inteiro(
        "MONITORE_MINUTOS_DESATUALIZACAO", 15
    )

    alertas, estados = avaliar_alertas(
        por_pc, mapa_pcs, limites, janela, max_segundos
    )
    status_pcs = gerar_status(
        mapa_pcs, por_pc, estados, limites, agora, minutos_desatualizacao
    )
    status_torres = gerar_status_torres(status_pcs)
    mineradoras = gerar_saude_mineradoras(status_torres, alertas, agora)
    resumo_gerencial = gerar_resumo_gerencial(
        status_pcs, status_torres, mineradoras, alertas, agora
    )
    alertas_diarios = agregar_por_dia(alertas)

    dashboard = {
        "atualizado_em": resumo_gerencial["ATUALIZADO_EM"],
        "kpis": resumo_gerencial,
        "mineradoras": mineradoras,
        "status_torres": status_torres,
        "status_pcs": status_pcs,
        "alertas_diarios": alertas_diarios,
        "processos_destaque": processos_destaque,
    }

    return {
        "historico_hardware.json": hardware,
        "resumo_hardware.json": resumo_hardware(por_pc),
        "status_pcs.json": status_pcs,
        "status_torres.json": status_torres,
        "saude_mineradoras.json": mineradoras,
        "alertas.json": alertas,
        "alertas_diarios.json": alertas_diarios,
        "processos_destaque.json": processos_destaque,
        "resumo_gerencial.json": resumo_gerencial,
        "dashboard.json": dashboard,
    }


# ---------------------------------------------------------------------------
# ISAAC — Dashboard preditiva: ultimas-24h.json por hostname
# Regras preservadas de etl_separada/isaac/etl_pipeline-isaac.py.
# ---------------------------------------------------------------------------


def isaac_num(valor, padrao=None):
    if valor is None or str(valor).strip() == "":
        return padrao
    try:
        return float(str(valor).strip().replace(",", "."))
    except ValueError:
        return padrao


def isaac_para_iso_utc(data_br, hora, fuso):
    """'31/10/2026' + '17:44:19' no fuso da torre -> '2026-10-31T20:44:19.000Z'"""
    try:
        d = datetime.strptime(f"{data_br} {hora}", "%d/%m/%Y %H:%M:%S").replace(tzinfo=ZoneInfo(fuso))
    except ValueError:
        return None
    return d.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def isaac_parse_iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def isaac_pct_ok(v):
    return v is not None and 0 <= v <= 100


def isaac_metric_pct(v):
    """Aceita percentual válido; retorna None para componente não configurado/ausente."""
    return v if isaac_pct_ok(v) else None


def isaac_hw_para_contrato(linha, fuso):
    host = (linha.get("PC_INDUSTRIAL") or "").strip()
    t = isaac_para_iso_utc(linha.get("DATA", ""), linha.get("HORA", ""), fuso)
    cpu = isaac_metric_pct(isaac_num(linha.get("CPU_TOTAL_PCT")))
    ram = isaac_metric_pct(isaac_num(linha.get("RAM_TOTAL_PCT")))
    dsk = isaac_metric_pct(isaac_num(linha.get("DISCO_TOTAL_PCT")))
    ram_mb = isaac_num(linha.get("RAM_TOTAL_MB"))
    qtd = isaac_num(linha.get("QTD_PROCESSOS"))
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


def isaac_pr_para_contrato(linha, fuso):
    host = (linha.get("PC_INDUSTRIAL") or "").strip()
    t = isaac_para_iso_utc(linha.get("DATA", ""), linha.get("HORA", ""), fuso)
    pid = isaac_num(linha.get("PID"))
    nome = (linha.get("PROCESSO") or "").strip()
    cpu_g = isaac_metric_pct(isaac_num(linha.get("PROC_CPU_GLOBAL_PCT")))
    cpu_a = isaac_num(linha.get("PROC_CPU_ABSOLUTA_PCT"))
    ram_pct = isaac_metric_pct(isaac_num(linha.get("PROC_RAM_PCT")))
    ram_mb = isaac_num(linha.get("PROC_RAM_MB"))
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
    io = isaac_num(linha.get("PROC_DISCO_IO_MBS"))
    if io is not None and io >= 0:
        reg["procDiscoIoMbs"] = io
    return reg


def isaac_decimar_processos(registros, passo_min):
    """Mantém a rodada mais recente e, para trás, uma rodada a cada ~passo_min minutos."""
    if not registros or passo_min <= 0:
        return registros
    instantes = sorted({r["dataHora"] for r in registros}, reverse=True)
    mantidos, ultimo = set(), None
    for t in instantes:
        dt = isaac_parse_iso(t)
        if ultimo is None or (ultimo - dt).total_seconds() >= passo_min * 60 - 5:
            mantidos.add(t)
            ultimo = dt
    return [r for r in registros if r["dataHora"] in mantidos]


def isaac_mediana_intervalo(hw):
    ts = [isaac_parse_iso(r["dataHora"]) for r in hw[-300:]]
    deltas = [(b - a).total_seconds() for a, b in zip(ts, ts[1:]) if 0 < (b - a).total_seconds() < 3600]
    return int(round(statistics.median(deltas))) if deltas else 10


def isaac_montar_ouro(host, hw_novos, pr_novos, existente, cfg):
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
    fim = isaac_parse_iso(hw_l[-1]["dataHora"])
    corte_hw = (fim - timedelta(hours=cfg["horas_ouro"])).isoformat().replace("+00:00", "Z")
    corte_pr = (fim - timedelta(hours=cfg["horas_processos"])).isoformat().replace("+00:00", "Z")
    hw_l = [r for r in hw_l if isaac_parse_iso(r["dataHora"]) >= isaac_parse_iso(corte_hw)]
    pr_l = [r for r in pr.values() if isaac_parse_iso(r["dataHora"]) >= isaac_parse_iso(corte_pr)]
    pr_l = isaac_decimar_processos(pr_l, cfg["passo_processos_min"])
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
        "intervaloSegundos": isaac_mediana_intervalo(hw_l),
        "hardware": hw_l,
        "processos": pr_l,
    }


# ---------------------------------------------------------------------------
def configuracao_isaac():
    """Mesmos padroes de janela e amostragem do pipeline separado do Isaac."""
    config = {
        "fuso": os.getenv("FUSO_CAPTURA") or os.getenv("MONITORE_FUSO_CAPTURAS") or "America/Sao_Paulo",
        "horas_ouro": float(os.getenv("HORAS_OURO", "24")),
        "horas_processos": float(os.getenv("HORAS_PROCESSOS_OURO", "6")),
        "passo_processos_min": float(os.getenv("PASSO_PROCESSOS_MIN", "5")),
    }
    ZoneInfo(config["fuso"])
    for campo in ("horas_ouro", "horas_processos", "passo_processos_min"):
        if not math.isfinite(config[campo]) or config[campo] < 0:
            raise ValueError(f"Configuracao do Isaac invalida: {campo}")
    return config


def ler_isaac_existente(hostname, cliente=None, bucket=None):
    nome = f"{hostname}/ultimas-24h.json"
    try:
        if cliente is not None and bucket:
            bruto = ler_objeto(cliente, bucket, f"gold/{nome}").decode("utf-8-sig")
        else:
            bruto = (Path(PASTA_GOLD) / nome).read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return None
    except ClientError as erro:
        if erro.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    try:
        return json.loads(bruto) if bruto else None
    except json.JSONDecodeError:
        print(f"JSON do Isaac invalido; sera recriado: {nome}")
        return None


def gravar_saidas_isaac(hardware, processos, cliente=None, bucket=None):
    """Consolida a Silver com o JSON anterior, sem alterar as outras dashboards."""
    config = configuracao_isaac()
    por_host_hw, por_host_proc = defaultdict(list), defaultdict(list)
    for registros, converter, grupos in (
        (hardware, isaac_hw_para_contrato, por_host_hw),
        (processos, isaac_pr_para_contrato, por_host_proc),
    ):
        for registro in registros:
            item = converter(registro, config["fuso"])
            if item:
                host = item["hostname"].strip().upper()
                if host in (".", "..") or "/" in host or "\\" in host:
                    raise ValueError("Hostname invalido para saida do Isaac")
                grupos[host].append(item)
    gravados = []
    for host in sorted(por_host_hw):
        existente = ler_isaac_existente(host, cliente, bucket)
        payload = isaac_montar_ouro(host, por_host_hw[host], por_host_proc[host], existente, config)
        if payload:
            nome = f"{host}/ultimas-24h.json"
            gravar_saida_flat(nome, payload, cliente, bucket)
            gravados.append(nome)
    return gravados


# ---------------------------------------------------------------------------
# Orquestracao em lote (todas as dashboards)
# ---------------------------------------------------------------------------

def listar_arquivos_silver(origem="local", cliente=None, bucket=None, pasta=None, prefixo=None):
    """Devolve [(nome, texto)] de todos os CSVs da silver."""
    arquivos = []
    if origem == "s3":
        if cliente is None or not bucket:
            raise ValueError("cliente S3 e bucket sao obrigatorios no modo S3.")
        prefixo = prefixo or "silver/"
        print(f"[S3] Listando CSVs em s3://{bucket}/{prefixo}", flush=True)
        for chave in sorted(listar_objetos(cliente, bucket, prefixo)):
            if not chave.lower().endswith(("_hardware.csv", "_processos.csv")):
                continue
            print(f"[S3] Lendo {chave}", flush=True)
            arquivos.append((
                chave.rsplit("/", 1)[-1],
                ler_objeto(cliente, bucket, chave).decode("utf-8-sig"),
            ))
        print(f"[S3] Leitura concluida: {len(arquivos)} CSVs", flush=True)
        return arquivos

    pasta = pasta or PASTA_SILVER
    for caminho in sorted(glob.glob(os.path.join(pasta, "**", "*.csv"), recursive=True)):
        nome = os.path.basename(caminho)
        with open(caminho, "r", newline="", encoding="utf-8-sig") as arquivo:
            arquivos.append((nome, arquivo.read()))
    return arquivos


def separar_arquivos(arquivos):
    hardware = []
    processos = []
    for nome, texto in arquivos:
        minusculo = nome.lower()
        if minusculo.endswith("_hardware.csv"):
            hardware.append((nome, texto))
        elif minusculo.endswith("_processos.csv"):
            processos.append((nome, texto))
    return hardware, processos


def carregar_silver_completo(hw_arquivos, proc_arquivos, mapa_pcs):
    hardware = []
    ignorados = set()
    for _, texto in hw_arquivos:
        hardware.extend(
            enriquecer_hardware(ler_csv_texto(texto), mapa_pcs, ignorados)
        )
    hardware.sort(key=lambda item: item["DATA_HORA"])

    processos = []
    ultimas_capturas = {}
    rankings = {}
    for _, texto in proc_arquivos:
        for processo in enriquecer_processos(ler_csv_texto(texto), mapa_pcs):
            processos.append(processo)
            try:
                atualizar_top_processos(processo, ultimas_capturas, rankings)
            except (KeyError, ValueError, TypeError):
                continue
    processos.sort(key=lambda item: str(item.get("DATA_HORA") or ""))

    return hardware, processos, formatar_top_processos(rankings), ignorados


def gravar_saida_flat(nome, dados, cliente=None, bucket=None):
    if cliente is not None and bucket:
        cliente.put_object(
            Bucket=bucket,
            Key=f"gold/{nome}",
            Body=json_para_bytes(dados),
            ContentType="application/json",
        )
        print(f"silver -> gold: gold/{nome}")
    else:
        escrever_json_local(os.path.join(PASTA_GOLD, nome), dados)
        print(f"Gerado: gold/{nome}")


def gravar_torre_em_lote(hw_arquivos, mapa_pcs, limites, cliente=None, bucket=None):
    total = 0
    ordenados = sorted(hw_arquivos, key=lambda item: (
        instante_do_nome(item[0]) or datetime.min.replace(tzinfo=timezone.utc)
    ))
    for nome, texto in ordenados:
        registros = ler_csv_texto(texto)
        por_host = defaultdict(list)
        for registro in registros:
            hostname = str(registro.get("PC_INDUSTRIAL") or "").strip()
            if hostname:
                por_host[hostname].append(registro)

        instante = instante_do_nome(nome) or datetime.now(timezone.utc)
        capturado_em = iso_utc(instante)
        identificador = nome.rsplit(".", 1)[0]

        for hostname, subset in por_host.items():
            payload = construir_payload_torre(
                subset, mapa_pcs, limites, identificador, capturado_em, hostname,
            )
            corpo = json_para_bytes(payload)
            if cliente is not None and bucket:
                chave_gold = chave_objeto("gold", hostname, instante, extensao="json")
                for destino in (chave_gold, f"gold/{hostname}/latest.json"):
                    cliente.put_object(
                        Bucket=bucket,
                        Key=destino,
                        Body=corpo,
                        ContentType="application/json",
                    )
                    print(f"silver -> gold: {destino}")
            else:
                caminho = caminho_torre_local(hostname, instante)
                escrever_json_local(caminho, payload)
                latest = os.path.join(PASTA_GOLD, hostname, "latest.json")
                escrever_json_local(latest, payload)
                print(f"Gerado: {os.path.relpath(caminho, PASTA_GOLD)}")
            total += 1
    return total


def executar(
    origem="local",
    bucket=None,
    cliente=None,
    referencia=None,
    sem_banco=False,
    pasta_silver=None,
    pasta_gold=None,
    pasta_ouro=None,
    prefixo_silver=None,
):
    """Executa todas as saidas em uma unica passada."""
    global PASTA_SILVER, PASTA_GOLD, PASTA_OURO
    if pasta_silver:
        PASTA_SILVER = pasta_silver
    if pasta_gold:
        PASTA_GOLD = pasta_gold
        if not pasta_ouro:
            PASTA_OURO = pasta_gold
    if pasta_ouro:
        PASTA_OURO = pasta_ouro

    agora = datetime.now(fuso_capturas())
    referencia = referencia or agora.replace(tzinfo=None)
    if referencia.tzinfo is not None:
        referencia = referencia.astimezone(fuso_capturas()).replace(tzinfo=None)
    erros = {}

    arquivos = listar_arquivos_silver(origem, cliente, bucket, PASTA_SILVER, prefixo_silver)
    hw_arquivos, proc_arquivos = separar_arquivos(arquivos)
    if not hw_arquivos and not proc_arquivos:
        raise FileNotFoundError(
            "Nenhum CSV de hardware/processos encontrado em "
            f"{('s3://' + str(bucket) + '/' + (prefixo_silver or 'silver/')) if origem == 's3' else PASTA_SILVER}."
        )

    if sem_banco:
        proc_raw = [
            registro
            for _, texto in proc_arquivos
            for registro in ler_csv_texto(texto)
        ]
        mapa_pcs, _ = montar_mapa_pcs_sem_banco(proc_raw)
        pcs_registros = list(mapa_pcs.values())
        limites_registros = []
        limites = {}
    else:
        print("[MYSQL] Consultando cadastros e limites", flush=True)
        pcs_registros, limites_registros = carregar_dados_banco()
        print(f"[MYSQL] Consulta concluida: {len(pcs_registros)} PCs", flush=True)
        mapa_pcs = montar_mapa_pcs(pcs_registros)
        limites = montar_mapa_limites(limites_registros)

    print("[TRATAMENTO] Enriquecendo hardware e processos", flush=True)
    hardware, processos, processos_destaque, ignorados = carregar_silver_completo(
        hw_arquivos, proc_arquivos, mapa_pcs
    )

    # JEFF: um JSON por hostname/captura + latest.json.
    try:
        total_torre = gravar_torre_em_lote(
            hw_arquivos, mapa_pcs, limites, cliente=cliente, bucket=bucket
        )
    except Exception as erro:  # noqa: BLE001
        erros["torre"] = str(erro)
        total_torre = 0
        print("ERRO na dashboard de torre:", erro)

    # 2) Dashboard de processos (Amanda) + historico comum.
    try:
        saida_processos, historico_processos = construir_saida_processos(
            processos, limites
        )
        gravar_saida_flat(
            "processos_atencao.json", saida_processos, cliente, bucket
        )
        gravar_saida_flat(
            "historico_processos.json", historico_processos, cliente, bucket
        )
    except Exception as erro:  # noqa: BLE001
        erros["processos"] = str(erro)
        print("ERRO na dashboard de processos:", erro)

    # 3) Panorama operacional (Duda).
    try:
        saidas_panorama = construir_saidas_panorama(
            pcs_registros, limites_registros, hw_arquivos, referencia
        )
        gravar_panorama(saidas_panorama, cliente=cliente, bucket=bucket)
    except Exception as erro:  # noqa: BLE001
        erros["panorama"] = str(erro)
        print("ERRO no panorama:", erro)

    # 4) Dashboard gerencial (Arthur).
    try:
        saidas_gerenciais = construir_saidas_gerenciais(
            hardware, processos_destaque, mapa_pcs, limites, agora
        )
        for nome, dados in saidas_gerenciais.items():
            gravar_saida_flat(nome, dados, cliente, bucket)
    except Exception as erro:  # noqa: BLE001
        erros["gerencial"] = str(erro)
        print("ERRO na dashboard gerencial:", erro)

    # 5) ISAAC: contrato preditivo por hostname em maiusculas, com historico UTC.
    try:
        saidas_isaac = gravar_saidas_isaac(hardware, processos, cliente, bucket)
    except Exception as erro:  # noqa: BLE001
        saidas_isaac = []
        erros["isaac"] = str(erro)
        print("ERRO na dashboard preditiva do Isaac:", erro)

    print(
        f"Lote concluido: {len(hw_arquivos)} hardware, "
        f"{len(proc_arquivos)} processos, {len(hardware)} leituras, "
        f"{len(processos)} processos tratados, {total_torre} capturas de torre."
    )
    if ignorados:
        print("Hostnames ignorados:", sorted(ignorados))
    if erros:
        print("Falhas:", erros)
        raise RuntimeError(f"Falha no tratamento unificado: {erros}")

    return {
        "torre": total_torre,
        "hardware": len(hardware),
        "processos": len(processos),
        "arquivos_hardware": len(hw_arquivos),
        "arquivos_processos": len(proc_arquivos),
        "isaac": saidas_isaac,
        "erros": erros,
    }


def lambda_handler(event, context, cliente=None):
    """Entrada unificada: evento S3 ou chamada agendada; gera todas as saidas."""
    print("[INICIO-V2] Handler de tratamento iniciado", flush=True)
    evento = event or {}
    if "Records" not in evento:
        return lote_handler(evento, context, cliente)
    buckets = set()
    for registro in evento["Records"]:
        if (registro.get("eventSource") != "aws:s3"
                or not registro.get("eventName", "").startswith("ObjectCreated:")):
            continue
        chave = unquote_plus(registro["s3"]["object"]["key"])
        if chave.startswith("silver/") and chave.lower().endswith(("_hardware.csv", "_processos.csv")):
            buckets.add(registro["s3"]["bucket"]["name"])
    return {"statusCode": 200, "processados": [
        lote_handler({"bucket": bucket}, context, cliente)["body"]
        for bucket in sorted(buckets)
    ]}


def main(argv=None):
    global PASTA_SILVER, PASTA_GOLD, PASTA_OURO
    carregar_env()
    CONFIG_BANCO.update(configurar_banco())
    PASTA_SILVER = os.getenv("MONITORE_SILVER_DIR") or str(RAIZ_PROJETO / "silver")
    PASTA_GOLD = os.getenv("MONITORE_GOLD_DIR") or str(RAIZ_PROJETO / "gold")
    PASTA_OURO = os.getenv("MONITORE_OURO_DIR") or PASTA_GOLD
    parser = argparse.ArgumentParser(
        description="Tratamento unificado MonitOre (todas as dashboards)"
    )
    parser.add_argument(
        "--s3", action="store_true",
        help="executa localmente lendo prata/ e gravando os JSONs no S3",
    )
    parser.add_argument(
        "--bucket", default=None,
        help="bucket S3; ativa o lote S3 local (com --s3, aceita S3_BUCKET)",
    )
    parser.add_argument("--prefixo-prata", default="prata/",
                        help="prefixo dos CSVs no S3; padrao prata/; permite filtrar uma subpasta")
    parser.add_argument(
        "--sem-banco", action="store_true",
        help="nao consulta o MySQL; usa hostnames dos processos e limites vazios",
    )
    parser.add_argument(
        "--data-referencia", default=None,
        help="data de referencia do panorama: YYYY-MM-DD ou YYYY-MM-DDTHH:MM:SS",
    )
    parser.add_argument("--silver", default=None, help="pasta local da silver")
    parser.add_argument("--gold", default=None, help="pasta local da gold")
    parser.add_argument("--ouro", default=None, help="pasta local do panorama")
    args = parser.parse_args(argv)
    usar_s3 = args.s3 or bool(args.bucket)
    bucket = args.bucket or os.getenv("S3_BUCKET")
    if usar_s3:
        if not bucket:
            parser.error("--s3 exige --bucket ou a variavel S3_BUCKET.")
        if not args.prefixo_prata.startswith("prata/"):
            parser.error("--prefixo-prata deve comecar com prata/")
        if args.silver or args.gold or args.ouro:
            parser.error("Pastas locais --silver, --gold e --ouro nao se aplicam ao modo S3")
    elif args.prefixo_prata != "prata/":
        parser.error("--prefixo-prata exige --bucket ou --s3")

    referencia = None
    if args.data_referencia:
        referencia = datetime.fromisoformat(args.data_referencia)
        if len(args.data_referencia) == 10:
            referencia = referencia.replace(hour=23, minute=59, second=59)

    cliente = None
    if usar_s3:
        cliente = criar_cliente_s3()

    resultado = executar(
        origem="s3" if usar_s3 else "local",
        bucket=bucket if usar_s3 else None,
        cliente=cliente,
        referencia=referencia,
        sem_banco=args.sem_banco,
        pasta_silver=args.silver,
        pasta_gold=args.gold,
        pasta_ouro=args.ouro,
        prefixo_silver=args.prefixo_prata if usar_s3 else None,
    )
    print(json.dumps(resultado, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
