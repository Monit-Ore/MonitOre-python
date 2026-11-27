import csv
import hashlib
import io
import json
import math
import re
import unicodedata
from collections import defaultdict
from datetime import datetime, timedelta
from functools import lru_cache
from tempfile import TemporaryFile
from time import monotonic

from pipeline_config import (
    chave_s3,
    cliente_s3,
    configuracao_banco,
    configuracao_s3,
    configurar_inteiro,
    escrever_objeto,
    fuso_capturas,
    json_para_bytes,
    listar_objetos,
    parse_data_hora_csv,
    registrar_tempo,
)


COMPONENTES = {
    "CPU": {
        "coluna": "CPU_TOTAL_PCT",
        "aliases": ("cpu", "processador"),
    },
    "RAM": {
        "coluna": "RAM_TOTAL_PCT",
        "aliases": ("ram", "memoria", "memoriaram"),
    },
    "DISCO": {
        "coluna": "DISCO_TOTAL_PCT",
        "aliases": ("disco", "armazenamento", "hd", "ssd"),
    },
}

CAMPOS_PROCESSO = (
    "PROC_CPU_ABSOLUTA_PCT",
    "PROC_CPU_GLOBAL_PCT",
    "PROC_RAM_PCT",
    "PROC_RAM_MB",
)

PRIORIDADE = {
    "Desconhecido": -1,
    "Normal": 0,
    "Atenção": 1,
    "Crítico": 2,
}

LOTE_PATTERN = re.compile(
    r"\d{2}-\d{2}-\d{4}_\d{2}-\d{2}-\d{2}_[^/]+"
)


def numero(valor):
    if valor is None:
        return None

    try:
        resultado = float(str(valor).strip().replace(",", "."))
    except ValueError:
        return None

    return resultado if math.isfinite(resultado) else None


def normalizar_nome(valor):
    texto = unicodedata.normalize("NFD", str(valor or "").lower())
    return "".join(caractere for caractere in texto if caractere.isalnum())


def identificar_componente(nome):
    nome = normalizar_nome(nome)

    for componente, configuracao in COMPONENTES.items():
        if any(alias in nome for alias in configuracao["aliases"]):
            return componente

    return None


def carregar_dados_banco():
    import mysql.connector

    config = configuracao_banco()

    if not all(config.get(campo) for campo in ("host", "user", "password")):
        raise ValueError("Configure MYSQL_HOST, MYSQL_USER e MYSQL_PASSWORD.")

    conexao = mysql.connector.connect(**config)

    try:
        cursor = conexao.cursor(dictionary=True)

        try:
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
                INNER JOIN componente c
                    ON c.id_componente = la.fk_componente
                """
            )
            limites = cursor.fetchall()

            return pcs, limites
        finally:
            cursor.close()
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


def ler_linhas_s3(cliente, bucket, chave):
    corpo = cliente.get_object(Bucket=bucket, Key=chave)["Body"]

    try:
        with io.TextIOWrapper(
            corpo,
            encoding="utf-8-sig",
            errors="replace",
            newline="",
        ) as texto:
            yield from csv.DictReader(texto, delimiter=";")
    finally:
        corpo.close()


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
            registro[campo] = numero(registro.get(campo))

        yield registro


def enriquecer_processos(registros, mapa_pcs):
    for registro in registros:
        hostname = str(registro.get("PC_INDUSTRIAL") or "").strip()
        pc = mapa_pcs.get(hostname)

        if pc is None:
            continue

        adicionar_dados_pc(registro, pc)

        for campo in CAMPOS_PROCESSO:
            registro[campo] = numero(registro.get(campo))

        yield registro


@lru_cache(maxsize=256)
def horario_captura(data, hora):
    return parse_data_hora_csv(data, hora)


def atualizar_top_processos(processo, ultimas_capturas, rankings):
    id_pc = processo["ID_PC_INDUSTRIAL"]
    captura = (
        horario_captura(processo["DATA"], processo["HORA"]),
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


def carregar_silver(cliente, config, mapa_pcs, arquivo_processos):
    bucket = config["bucket"]
    prefixo = chave_s3("silver", "")
    prefixo_qualidade = prefixo + "qualidade/"

    print("Listando objetos do Silver", flush=True)
    chaves = set(listar_objetos(cliente, bucket, prefixo))
    marcadores = sorted(
        chave for chave in chaves
        if chave.startswith(prefixo_qualidade) and chave.endswith(".json")
    )

    hardware = []
    ignorados = set()
    ultimas_capturas = {}
    rankings = {}
    total_lotes = 0
    total_processos = 0
    inicio = monotonic()

    arquivo_processos.write(b"[")

    for marcador in marcadores:
        lote = marcador[len(prefixo_qualidade):-5]
        if not LOTE_PATTERN.fullmatch(lote):
            continue

        chave_hw = f"{prefixo}{lote}_LIMPEZA_HARDWARE.csv"
        chave_proc = f"{prefixo}{lote}_LIMPEZA_PROCESSOS.csv"

        if chave_hw not in chaves or chave_proc not in chaves:
            continue

        hardware.extend(
            enriquecer_hardware(
                ler_linhas_s3(cliente, bucket, chave_hw),
                mapa_pcs,
                ignorados,
            )
        )

        for processo in enriquecer_processos(
            ler_linhas_s3(cliente, bucket, chave_proc),
            mapa_pcs,
        ):
            if total_processos:
                arquivo_processos.write(b",\n")

            linha = json.dumps(
                processo,
                ensure_ascii=False,
                separators=(",", ":"),
            )
            arquivo_processos.write(linha.encode("utf-8"))
            atualizar_top_processos(processo, ultimas_capturas, rankings)
            total_processos += 1

        total_lotes += 1
        print(
            f"Silver: lote={lote} | lotes={total_lotes} | "
            f"hardware={len(hardware)} | processos={total_processos} | "
            f"tempo={monotonic() - inicio:.1f}s",
            flush=True,
        )

    arquivo_processos.write(b"]")
    arquivo_processos.seek(0)

    hardware.sort(key=lambda item: item["DATA_HORA"])
    return hardware, ignorados, total_processos, formatar_top_processos(rankings)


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


def componentes_configurados(limites, id_pc):
    return [
        componente for componente in COMPONENTES
        if limites.get((id_pc, componente), {}).get("atencao") is not None
    ]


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
                classificacao = classificar(leitura.get(coluna), limite)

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


def pior_estado(estados):
    return max(estados, key=PRIORIDADE.get, default="Normal")


def gerar_status(mapa_pcs, por_pc, estados, limites, agora, minutos_desatualizacao):
    status = []
    fuso = fuso_capturas()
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
            componentes.items(),
            key=lambda item: item[1],
            default=(None, 0),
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


def lambda_handler(event, context):
    inicio = monotonic()
    agora = datetime.now(fuso_capturas())
    config = configuracao_s3()
    cliente = cliente_s3()

    janela = configurar_inteiro("MONITORE_JANELA_ALERTA", 6)
    max_segundos = configurar_inteiro("MONITORE_JANELA_MAX_SEGUNDOS", 30)
    minutos_desatualizacao = configurar_inteiro(
        "MONITORE_MINUTOS_DESATUALIZACAO", padrao=15
    )

    print("Consultando cadastros e limites no MySQL", flush=True)
    registros_pcs, registros_limites = carregar_dados_banco()
    mapa_pcs = montar_mapa_pcs(registros_pcs)
    limites = montar_mapa_limites(registros_limites)

    print(
        f"MySQL concluído em {monotonic() - inicio:.1f}s | "
        f"PCs cadastrados={len(mapa_pcs)}",
        flush=True,
    )

    with TemporaryFile(mode="w+b", dir="/tmp") as arquivo_processos:
        hardware, ignorados, total_processos, processos_destaque = carregar_silver(
            cliente, config, mapa_pcs, arquivo_processos
        )

        print("Enviando historico_processos.json", flush=True)
        cliente.upload_fileobj(
            arquivo_processos,
            config["bucket"],
            chave_s3("gold", "historico_processos.json"),
            ExtraArgs={"ContentType": "application/json"},
        )

    print("Calculando alertas e indicadores", flush=True)

    por_pc = defaultdict(list)
    for registro in hardware:
        por_pc[registro["ID_PC_INDUSTRIAL"]].append(registro)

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

    saidas = {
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

    for nome, dados in saidas.items():
        print(f"Enviando {nome}", flush=True)
        escrever_objeto(
            cliente,
            config["bucket"],
            chave_s3("gold", nome),
            json_para_bytes(dados),
            "application/json",
        )

    print(
        f"Gold concluído em {monotonic() - inicio:.1f}s | "
        f"hostnames ignorados={sorted(ignorados)}",
        flush=True,
    )

    return {
        "arquivos_gold": len(saidas) + 1,
        "hardware": len(hardware),
        "processos": total_processos,
        "alertas": len(alertas),
    }