"""Tratamento silver -> gold APENAS da dashboard de torre.

ATENCAO: este arquivo cobre somente o payload consumido por
src/services/dashboardService.js (JSON datado + latest.json por hostname).
Ele NAO substitui tratamento.py, tratamento-amanda.py, tratamento-duda.py
nem arthur/tratamento-arthur.py, que produzem outras saidas (processos,
panoramas, status gerencial, alertas, historico etc.) para dashboards
distintas. Nao use este arquivo como tratamento.py sem mapear e preservar
todas essas saidas.

- le o CSV de hardware da silver;
- consulta PC/torre/limites no MySQL;
- grava o JSON datado e o latest.json na gold.
"""

import csv
import io
import json
import os
import re
from datetime import datetime, timezone
from urllib.parse import unquote_plus

import boto3
import mysql.connector

REGEX_TIMESTAMP = re.compile(r"_(\d{8}-\d{6})(?:_[^/]+)?\.[^.]+$")

COMPONENTES = (
    {
        "nome": "CPU",
        "colunas": ("CPU_TOTAL_PCT",),
        "chave": "cpu",
        "label": "CPU",
        "cor": "#ffd741",
    },
    {
        "nome": "RAM",
        "colunas": ("RAM_TOTAL_PCT",),
        "chave": "ram",
        "label": "RAM",
        "cor": "#3498db",
    },
    {
        "nome": "DISCO",
        "colunas": ("DISCO_TOTAL_PCT", "DISCO_USO_PCT"),
        "chave": "disco",
        "label": "Disco",
        "cor": "#c49af5",
    },
)
COMPONENTES_POR_NOME = {item["nome"]: item for item in COMPONENTES}


def componentes_nomeados():
    return ((item["nome"], item) for item in COMPONENTES)

STATUS_JSON = {
    "Normal": "NORMAL",
    "Atenção": "ALERTA",
    "Crítico": "CRÍTICO",
}

CONFIG_BANCO = {
    "host": os.getenv("DB_HOST") or os.getenv("MYSQL_HOST") or "localhost",
    "user": os.getenv("DB_USER") or os.getenv("MYSQL_USER") or "root",
    "password": os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or "",
    "database": os.getenv("DB_DATABASE") or os.getenv("DB_NAME") or "monitore",
    "port": int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306"),
}


# CHAVES S3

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


def iso_utc(instante):
    if instante is None:
        return ""
    if instante.tzinfo is None:
        instante = instante.replace(tzinfo=timezone.utc)
    return instante.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


# LEITURA E CONVERSAO

def numero(valor):
    texto = str(valor if valor is not None else "").strip()
    if not texto or texto.upper() in ("NA", "N/A", "NONE"):
        return None
    try:
        return round(float(texto.replace(",", ".")), 2)
    except (ValueError, TypeError):
        return None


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


def criar_cliente_s3():
    return boto3.client("s3", region_name=os.getenv("AWS_REGION"))


def ler_objeto(cliente, bucket, chave):
    corpo = cliente.get_object(Bucket=bucket, Key=chave)["Body"]
    return corpo.read() if hasattr(corpo, "read") else str(corpo).encode("utf-8")


def json_para_bytes(dados):
    return (json.dumps(dados, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


# MYSQL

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
                pc.fk_torre,
                t.codigo AS codigo_torre,
                t.nome AS nome_torre,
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
        componente = str(registro.get("componente") or "").strip().upper()
        if componente not in COMPONENTES_POR_NOME:
            print("AVISO: componente nao reconhecido no banco:", registro.get("componente"))
            continue
        mapa[(registro["fk_pc_industrial"], componente)] = {
            "atencao": numero(registro.get("atencao")),
            "critico": numero(registro.get("critico")),
            "diario": numero(registro.get("limite_alerta_diario")),
        }
    return mapa


def classificar_alerta(valor, limite):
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


def valor_do_componente(registro, configuracao):
    for coluna in configuracao["colunas"]:
        valor = numero(registro.get(coluna))
        if valor is not None:
            return valor
    return None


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


# PAYLOAD DO DASHBOARD

def construir_payload(hardware, mapa_pcs, limites, identificador, capturado_em, hostname):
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

        for nome, configuracao in componentes_nomeados():
            limite = limites.get((id_pc, nome))
            if limite is None:
                continue

            valor = valor_do_componente(registro, configuracao)
            status = classificar_alerta(valor, limite)
            if status not in ("Atenção", "Crítico"):
                continue

            alertas.append({
                "DATA": registro.get("DATA"),
                "HORA": registro.get("HORA"),
                "PC_INDUSTRIAL": pc_hostname,
                "COMPONENTE": nome,
                "VALOR": valor,
                "LIMITE_ATENCAO": limite.get("atencao"),
                "LIMITE_CRITICO": limite.get("critico"),
                "TIPO_ALERTA": status,
                "MINERADORA": pc.get("mineradora"),
            })

    monitorados = []
    totais = [0] * len(COMPONENTES)

    for _, registro, pc in ultimos.values():
        id_pc = pc["id_pc_industrial"]
        for indice, (nome, configuracao) in enumerate(componentes_nomeados()):
            limite = limites.get((id_pc, nome))
            if limite is None:
                continue

            valor = valor_do_componente(registro, configuracao)
            status = classificar_alerta(valor, limite)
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
    for nome, configuracao in componentes_nomeados():
        chave = configuracao["chave"]
        limite = limites.get((id_pc_base, nome), {}) if id_pc_base else {}
        componentes_json[chave] = {
            "label": configuracao["label"],
            "cor": configuracao["cor"],
            "corLimite": configuracao["cor"],
            "alerta": limite.get("atencao"),
            "critico": limite.get("critico"),
        }
        limites_json[chave] = limite.get("diario") or 10
        cores_json[chave] = configuracao["cor"]

    # Calcula a data de cada alerta uma única vez.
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
        for nome, configuracao in componentes_nomeados()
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
            "limites": [limites_json[configuracao["chave"]] for configuracao in COMPONENTES],
            "cor": COMPONENTES[0]["cor"],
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


def processar_captura(texto, identificador="", capturado_em=None, hostname=None):
    """Processa o texto de um CSV silver e devolve somente o payload da gold."""
    print("-" * 60)
    print("processando captura:", identificador)

    hardware = ler_csv_texto(texto)
    registros_pcs, registros_limites = carregar_dados_banco()
    mapa_pcs = montar_mapa_pcs(registros_pcs)
    limites = montar_mapa_limites(registros_limites)

    print("PCs encontrados no banco:", len(mapa_pcs))
    print("limites carregados:", len(limites))

    payload = construir_payload(
        hardware,
        mapa_pcs,
        limites,
        identificador,
        capturado_em,
        hostname,
    )

    print("tratamento concluido")
    print("hardware tratado:", len(hardware))
    print("alertas identificados:", len(payload["historico"]))
    return payload


# S3 / LAMBDA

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


def lambda_handler(event, context, cliente=None):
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
