import argparse
import csv
import glob
import hashlib
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta

import mysql.connector

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PASTA_ENTRADA = os.getenv("MONITORE_SILVER_DIR", BASE_DIR)
PASTA_SAIDA = os.getenv(
    "MONITORE_GOLD_DIR",
    os.path.join(os.path.dirname(BASE_DIR), "public", "gold"),
)

CONFIG_BANCO = {
    "host": os.getenv("MYSQL_HOST") or os.getenv("DB_HOST"),
    "port": int(os.getenv("MYSQL_PORT") or os.getenv("DB_PORT") or "3306"),
    "user": os.getenv("MYSQL_USER") or os.getenv("DB_USER"),
    "password": os.getenv("MYSQL_PASSWORD") or os.getenv("DB_PASSWORD"),
    "database": os.getenv("MYSQL_DATABASE") or os.getenv("DB_NAME") or "monitore",
}


def ler_csv_texto(texto):
    leitor = csv.DictReader(texto.lstrip("\ufeff").splitlines(), delimiter=";")
    registros = []
    for linha in leitor:
        registro = {}
        for coluna, valor in linha.items():
            if coluna is not None:
                registro[coluna.strip()] = (
                    valor.strip() if valor is not None else ""
                )
        registros.append(registro)
    return registros


def parse_data_hora_csv(data, hora):
    return datetime.strptime(f"{data} {hora}", "%d/%m/%Y %H:%M:%S")


def registrar_tempo():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def escrever_json(caminho, dados):
    os.makedirs(os.path.dirname(caminho) or ".", exist_ok=True)
    with open(caminho, "w", encoding="utf-8") as arquivo:
        json.dump(dados, arquivo, ensure_ascii=False, indent=2)
        arquivo.write("\n")


# Mapeamento de severidade para exibição no dashboard.
# Crítico = vermelho, Atenção = amarelo, Normal = verde.
NIVEIS = ("Normal", "Atenção", "Crítico")
PRIORIDADE = {"Normal": 0, "Atenção": 1, "Crítico": 2}
CORES = {"Normal": "#3ddc57", "Atenção": "#ffd741", "Crítico": "#ff4d4d"}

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

SILVER_PROCESSOS_PATTERN = "_LIMPEZA_PROCESSOS.csv"


def numero(valor):
    if valor is None:
        return None
    texto = str(valor).strip().replace(",", ".")
    if texto.upper() in ("", "NA", "N/A", "NONE"):
        return None
    try:
        resultado = float(texto)
    except ValueError:
        return None
    if resultado != resultado or abs(resultado) == float("inf"):
        return None
    return resultado


def normalizar_nome(valor):
    import unicodedata

    texto = unicodedata.normalize("NFD", str(valor or "").lower())
    texto = "".join(c for c in texto if unicodedata.category(c) != "Mn")
    return "".join(c for c in texto if c.isalnum())


def identificar_componente(nome):
    normalizado = normalizar_nome(nome)
    for componente, cfg in COMPONENTES_PROCESSO.items():
        if any(alias in normalizado for alias in cfg["aliases"]):
            return componente
    return None


def carregar_dados_banco():
    if not all([
        CONFIG_BANCO["host"],
        CONFIG_BANCO["user"],
        CONFIG_BANCO["password"],
    ]):
        raise ValueError("configure MYSQL_HOST, MYSQL_USER e MYSQL_PASSWORD")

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
                la.critico
            FROM limite_alerta la
            INNER JOIN componente c ON c.id_componente = la.fk_componente
            """
        )
        limites = cursor.fetchall()
        cursor.close()
        return pcs, limites
    finally:
        conexao.close()


def montar_mapa_pcs(registros):
    mapa = {}
    for registro in registros:
        hostname = str(registro.get("hostname") or "").strip()
        if hostname:
            mapa[hostname] = registro
    return mapa


def montar_mapa_limites(registros):
    mapa = {}
    for registro in registros:
        componente = identificar_componente(registro.get("componente"))
        if componente is None:
            continue
        atencao = numero(registro.get("atencao"))
        critico = numero(registro.get("critico"))
        if atencao is None or critico is None or atencao >= critico:
            atencao = None
            critico = None
        mapa[(registro["fk_pc_industrial"], componente)] = {
            "atencao": atencao,
            "critico": critico,
        }
    return mapa


def montar_mapa_pcs_sem_banco(registros_processos):
    hostnames = sorted(
        {
            str(r.get("PC_INDUSTRIAL") or "").strip()
            for r in registros_processos
            if str(r.get("PC_INDUSTRIAL") or "").strip()
        }
    )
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


def listar_origens_silver_processos(usa_s3):
    return sorted(
        glob.glob(os.path.join(PASTA_ENTRADA, "*_LIMPEZA_PROCESSOS.csv"))
    )


def carregar_silver_processos(usa_s3):
    registros = []
    ids_lote = []

    for caminho in listar_origens_silver_processos(usa_s3):
        with open(caminho, "r", encoding="utf-8-sig", newline="") as arquivo:
            registros.extend(ler_csv_texto(arquivo.read()))

        nome = os.path.basename(caminho)
        ids_lote.append(nome.rsplit("_LIMPEZA_", 1)[0])

    return registros, sorted(set(ids_lote)), None


def enriquecer_processos(registros, mapa_pcs):
    enriquecidos = []
    for registro in registros:
        hostname = str(registro.get("PC_INDUSTRIAL") or "").strip()
        pc = mapa_pcs.get(hostname)
        if pc is None:
            continue
        try:
            data_hora = parse_data_hora_csv(registro["DATA"], registro["HORA"])
        except (KeyError, ValueError):
            continue

        item = dict(registro)
        item.update(
            {
                "DATA_HORA": data_hora.isoformat(timespec="seconds"),
                "ID_PC_INDUSTRIAL": pc["id_pc_industrial"],
                "ID_TORRE": pc["fk_torre"],
                "CODIGO_TORRE": pc.get("codigo_torre"),
                "NOME_TORRE": pc.get("nome_torre"),
                "ID_MINERADORA": pc.get("fk_mineradora"),
                "MINERADORA": pc.get("mineradora"),
            }
        )
        for campo in (
            "PROC_CPU_ABSOLUTA_PCT",
            "PROC_CPU_GLOBAL_PCT",
            "PROC_RAM_PCT",
            "PROC_RAM_MB",
        ):
            item[campo] = numero(registro.get(campo))
        item["PROCESSO"] = str(registro.get("PROCESSO") or "").strip()
        item["PID"] = str(registro.get("PID") or "").strip()
        item["RODADA"] = str(registro.get("RODADA") or "").strip()
        if item["PROCESSO"]:
            enriquecidos.append(item)

    return sorted(enriquecidos, key=lambda r: r["DATA_HORA"])


def classificar(valor, limite):
    if valor is None:
        return "Sem dados"
    atencao = limite.get("atencao")
    critico = limite.get("critico")
    if atencao is None or critico is None:
        return "Sem limite"
    if valor >= critico:
        return "Crítico"
    if valor >= atencao:
        return "Atenção"
    return "Normal"


def pior_nivel(niveis):
    pior = "Normal"
    for nivel in niveis:
        if PRIORIDADE.get(nivel, 0) > PRIORIDADE.get(pior, 0):
            pior = nivel
    return pior


def limites_pc(limites, id_pc):
    resultado = {}
    for componente in COMPONENTES_PROCESSO:
        resultado[componente] = limites.get(
            (id_pc, componente), {"atencao": None, "critico": None}
        )
    return resultado


def avaliar_processos(processos, limites):
    """
    Avalia cada registro de processo contra os limites de CPU/RAM do PC.
    Retorna lista de ocorrências com nível Crítico/Atenção/Normal.
    """
    ocorrencias = []
    for p in processos:
        id_pc = p["ID_PC_INDUSTRIAL"]
        limites_do_pc = limites_pc(limites, id_pc)
        avaliacoes = {}

        for componente, cfg in COMPONENTES_PROCESSO.items():
            valor = p.get(cfg["coluna"])
            limite = limites_do_pc[componente]
            nivel = classificar(valor, limite)
            avaliacoes[componente] = {
                "valor": valor,
                "nivel": nivel,
                "limite_atencao": limite["atencao"],
                "limite_critico": limite["critico"],
            }

        niveis_relevantes = [
            a["nivel"]
            for a in avaliacoes.values()
            if a["nivel"] in PRIORIDADE
        ]
        nivel_geral = pior_nivel(niveis_relevantes) if niveis_relevantes else "Normal"

        ocorrencias.append(
            {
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
            }
        )

    return ocorrencias


def consolidar_processos(ocorrencias):
    """
    Consolida por nome de processo e torre: mantém pior nível e métricas de pico.
    Consolidação por torre permite que filtros de torre/mineradora reflitam o estado
    real daquele recorte, sem perder o estado normalizado em outra torre.
    """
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
                "primeira_ocorrencia_alerta": oc["DATA_HORA"] if oc["NIVEL"] in ("Crítico", "Atenção") else None,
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

        # Nível atual = última captura vista para o processo (ordenado por DATA_HORA).
        atual["nivel_atual"] = oc["NIVEL"]

        # "nivel" guarda o pior nível enquanto o alerta estiver ativo.
        if oc["NIVEL"] in ("Crítico", "Atenção"):
            if PRIORIDADE.get(oc["NIVEL"], 0) > PRIORIDADE.get(atual["nivel"], 0):
                atual["nivel"] = oc["NIVEL"]
                atual["cor"] = CORES.get(oc["NIVEL"])
        elif oc["NIVEL"] == "Normal":
            # Só normaliza quando houver captura explícita como Normal.
            atual["nivel"] = "Normal"
            atual["cor"] = CORES.get("Normal")
            atual["primeira_ocorrencia_alerta"] = None
            atual["alerta_referencia"] = None

        # Guarda contexto do alerta mais grave/recente para exibição na dashboard.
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
                "componente": "CPU" if PRIORIDADE.get(oc.get("NIVEL_CPU"), 0) >= PRIORIDADE.get(oc.get("NIVEL_RAM"), 0) else "RAM",
                "valor_componente": oc.get("CPU_PCT") if PRIORIDADE.get(oc.get("NIVEL_CPU"), 0) >= PRIORIDADE.get(oc.get("NIVEL_RAM"), 0) else oc.get("RAM_PCT"),
            }
            atual_ref = atual.get("alerta_referencia")
            if atual_ref is None or PRIORIDADE.get(candidato["nivel"], 0) > PRIORIDADE.get(atual_ref["nivel"], 0) or (
                PRIORIDADE.get(candidato["nivel"], 0) == PRIORIDADE.get(atual_ref["nivel"], 0)
                and candidato["data_hora"] >= atual_ref["data_hora"]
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

        # Guarda amostra de alertas (crítico/atenção) para drill-down.
        if oc["NIVEL"] in ("Crítico", "Atenção"):
            if atual.get("primeira_ocorrencia_alerta") is None or oc["DATA_HORA"] < atual["primeira_ocorrencia_alerta"]:
                atual["primeira_ocorrencia_alerta"] = oc["DATA_HORA"]
            atual["alertas"].append(
                {
                    "data_hora": oc["DATA_HORA"],
                    "pc": oc.get("PC_INDUSTRIAL"),
                    "torre": oc.get("NOME_TORRE"),
                    "mineradora": oc.get("MINERADORA"),
                    "pid": oc.get("PID"),
                    "cpu_pct": oc.get("CPU_PCT"),
                    "ram_pct": oc.get("RAM_PCT"),
                    "ram_mb": oc.get("RAM_MB"),
                    "nivel": oc["NIVEL"],
                }
            )

    consolidados = []
    for item in por_processo.values():
        item["ids_pcs_afetados"] = sorted(item["ids_pcs_afetados"])
        item["ids_torres_afetadas"] = sorted(item["ids_torres_afetadas"])
        item["ids_mineradoras_afetadas"] = sorted(item["ids_mineradoras_afetadas"])
        item["pcs_afetados"] = len(item["pcs_afetados"])
        item["torres_afetadas"] = len(item["torres_afetadas"])
        item["mineradoras_afetadas"] = sorted(item["mineradoras_afetadas"])
        # Limita alertas para não inflar o JSON.
        # Se a última captura não foi Normal, o alerta continua ativo.
        # Isso evita "resolver" por ausência de dado novo.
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


def gerar_historico_processos(processos, limites):
    """
    Converte os registros do Silver (CSV) para JSON, preservando o histórico
    e adicionando classificação por limites de CPU/RAM.
    """
    historico = []
    for p in processos:
        id_pc = p["ID_PC_INDUSTRIAL"]
        limites_do_pc = limites_pc(limites, id_pc)
        nivel_cpu = classificar(p.get("PROC_CPU_GLOBAL_PCT"), limites_do_pc["CPU"])
        nivel_ram = classificar(p.get("PROC_RAM_PCT"), limites_do_pc["RAM"])
        nivel = pior_nivel([n for n in (nivel_cpu, nivel_ram) if n in PRIORIDADE])

        historico.append(
            {
                "DATA_HORA": p.get("DATA_HORA"),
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
            }
        )
    return historico


def gerar_resumo(processos_consolidados, total_monitorados):
    criticos = sum(1 for p in processos_consolidados if p["nivel"] == "Crítico")
    atencao = sum(1 for p in processos_consolidados if p["nivel"] == "Atenção")
    normais = sum(1 for p in processos_consolidados if p["nivel"] == "Normal")
    # Se total_monitorados vier do Silver (processos distintos), garante coerência.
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
    """Lista para 'Processos que precisam de atenção' na dashboard."""
    itens = []
    for p in processos_consolidados:
        if p["nivel"] not in ("Crítico", "Atenção"):
            continue
        ref = p.get("alerta_referencia") or {}
        itens.append(
            {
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
            }
        )
    return itens


def gerar_status_pcs(processos, limites):
    por_pc = defaultdict(list)
    for p in processos:
        por_pc[p["ID_PC_INDUSTRIAL"]].append(p)

    status = []
    for id_pc, itens in sorted(por_pc.items()):
        itens.sort(key=lambda item: item["DATA_HORA"])
        base = itens[-1]
        limites_do_pc = limites_pc(limites, id_pc)
        niveis = []
        for oc in itens:
            for componente, cfg in COMPONENTES_PROCESSO.items():
                nivel = classificar(oc.get(cfg["coluna"]), limites_do_pc[componente])
                if nivel in PRIORIDADE:
                    niveis.append(nivel)
        nivel_pc = pior_nivel(niveis)

        status.append(
            {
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
            }
        )
    return status


def gravar_gold(saidas, cliente, config):
    os.makedirs(PASTA_SAIDA, exist_ok=True)
    for nome, dados in saidas.items():
        escrever_json(os.path.join(PASTA_SAIDA, nome), dados)


def main():
    parser = argparse.ArgumentParser(
        description="Tratamento de processos MonitOre (dashboard processos/gerente)"
    )
    parser.add_argument("--local", action="store_true")
    parser.add_argument("--sem-banco", action="store_true")
    args = parser.parse_args()

    processos_raw, ids_lote, cliente = carregar_silver_processos(usa_s3=not args.local)

    if args.sem_banco:
        mapa_pcs, limites = montar_mapa_pcs_sem_banco(processos_raw)
    else:
        registros_pcs, registros_limites = carregar_dados_banco()
        mapa_pcs = montar_mapa_pcs(registros_pcs)
        limites = montar_mapa_limites(registros_limites)

    processos = enriquecer_processos(processos_raw, mapa_pcs)
    ocorrencias = avaliar_processos(processos, limites)
    consolidados = consolidar_processos(ocorrencias)
    historico_processos = gerar_historico_processos(processos, limites)

    nomes_distintos = {
        str(p.get("PROCESSO") or "").strip().lower()
        for p in processos
        if str(p.get("PROCESSO") or "").strip()
    }
    resumo = gerar_resumo(consolidados, total_monitorados=len(nomes_distintos))
    processos_atencao = gerar_processos_que_exigem_atencao(consolidados)
    status_pcs = gerar_status_pcs(ocorrencias, limites)

    pcs_com_atencao = sum(1 for s in status_pcs if s["STATUS_PC"] in ("Crítico", "Atenção"))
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
        # Lista completa consolidada por processo; dashboard pode filtrar por nivel.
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
        # Apenas Crítico/Atenção, pronto para a tabela "Processos que precisam de atenção".
        "processos_que_exigem_atencao": processos_atencao,
        "status_pcs": status_pcs,
    }

    saidas = {
        "processos_atencao.json": saida_principal,
        "historico_processos.json": historico_processos,
    }

    gravar_gold(saidas, cliente, None)

    print("registros de processo:", len(processos))
    print("processos distintos:", len(nomes_distintos))
    print("processos críticos:", resumo["criticos"])
    print("processos em atenção:", resumo["atencao"])
    print("processos normais:", resumo["normais"])
    print("arquivos Gold gerados:", len(saidas))
    print("diretorio Gold:", PASTA_SAIDA)


if __name__ == "__main__":
    main()
