import math
from datetime import datetime

from pipeline_config import (
    chave_s3, cliente_s3, configuracao_s3, escrever_objeto, json_para_bytes,
    ler_csv_texto, listar_objetos, registrar_tempo, OrigemArquivo,
    csv_para_bytes, parse_nome_captura, parse_nome_lote, slug_pc,
)

CAMPOS_BASE = ["RODADA", "PC_INDUSTRIAL", "DATA", "HORA"]

COLUNAS = {
    "HARDWARE": CAMPOS_BASE + [
        "CPU_TOTAL_PCT",
        "RAM_TOTAL_PCT",
        "RAM_TOTAL_MB",
        "DISCO_TOTAL_PCT",
        "QTD_PROCESSOS",
    ],
    "PROCESSOS": CAMPOS_BASE + [
        "PID",
        "PROCESSO",
        "PROC_CPU_ABSOLUTA_PCT",
        "PROC_CPU_GLOBAL_PCT",
        "PROC_RAM_PCT",
        "PROC_RAM_MB",
    ],
}

NUMERICOS = {
    "HARDWARE": {
        "CPU_TOTAL_PCT": (0, 100),
        "RAM_TOTAL_PCT": (0, 100),
        "RAM_TOTAL_MB": (0, None),
        "DISCO_TOTAL_PCT": (0, 100),
        "QTD_PROCESSOS": (0, None),
    },
    "PROCESSOS": {
        "PID": (0, None),
        "PROC_CPU_ABSOLUTA_PCT": (0, None),
        "PROC_CPU_GLOBAL_PCT": (0, 100),
        "PROC_RAM_PCT": (0, 100),
        "PROC_RAM_MB": (0, None),
    },
}


def numero(texto, minimo, maximo):
    valor_texto = str(texto or "").strip().replace(",", ".")
    if not valor_texto:
        return ""
    try:
        valor = float(valor_texto)
    except ValueError:
        return None
    if not math.isfinite(valor) or valor < minimo:
        return None
    if maximo is not None and valor > maximo:
        return None
    return valor


def validar_registro(registro, tipo):
    limpo = {
        chave.strip(): str(valor or "").strip()
        for chave, valor in registro.items()
        if chave
    }
    colunas = COLUNAS[tipo]
    if any(coluna not in limpo for coluna in colunas):
        return None

    if not all(limpo[campo] for campo in CAMPOS_BASE):
        return None

    try:
        datetime.strptime(f"{limpo['DATA']} {limpo['HORA']}", "%d/%m/%Y %H:%M:%S")
        int(limpo["RODADA"])
    except ValueError:
        return None

    if tipo == "PROCESSOS" and not limpo["PROCESSO"]:
        return None

    for campo, (minimo, maximo) in NUMERICOS[tipo].items():
        valor = numero(limpo[campo], minimo, maximo)
        if valor is None:
            return None
        limpo[campo] = valor
        if campo == "PID":
            if valor == "" or not valor.is_integer():
                return None
            limpo[campo] = int(valor)

    return {coluna: limpo[coluna] for coluna in colunas}


def chave_duplicata(registro, tipo):
    base = tuple(registro[campo] for campo in CAMPOS_BASE)
    if tipo == "HARDWARE":
        return base
    return base + (registro["PID"], registro["PROCESSO"])


def limpar_registros(registros, tipo):
    vistos = set()
    limpos = []
    rejeitados = 0

    for registro in registros:
        valido = validar_registro(registro, tipo)
        if valido is None:
            rejeitados += 1
            continue
        chave = chave_duplicata(valido, tipo)
        if chave in vistos:
            rejeitados += 1
            continue
        vistos.add(chave)
        limpos.append(valido)

    def ordem(registro):
        data_hora = datetime.strptime(
            f"{registro['DATA']} {registro['HORA']}",
            "%d/%m/%Y %H:%M:%S",
        )
        rodada = int(registro["RODADA"])
        extra = registro.get("PID", 0)
        return data_hora, rodada, extra

    return sorted(limpos, key=ordem), rejeitados


def pc_do_csv(origem, cliente=None):
    texto = origem.ler_bytes(cliente).decode("utf-8-sig", errors="replace")
    registros = ler_csv_texto(texto)
    if not registros:
        return None
    primeiro = registros[0]
    identificador = primeiro.get("PC_INDUSTRIAL") or primeiro.get("SERVIDOR") or ""
    return slug_pc(identificador) if identificador.strip() else None


def listar_origens():
    config = configuracao_s3()
    cliente = cliente_s3()
    origens = [
        OrigemArquivo(chave)
        for chave in listar_objetos(cliente, config["bucket"], chave_s3("bronze", ""))
    ]
    return origens, cliente


def montar_lotes(origens, cliente=None):
    lotes = {}

    def obter_lote(prefixo_data, pc):
        chave = f"{prefixo_data}_{pc}"
        return lotes.setdefault(chave, {
            "id": chave,
            "data_hora": datetime.strptime(prefixo_data, "%d-%m-%Y_%H-%M-%S"),
            "prefixo_data": prefixo_data,
            "pc": pc,
            "marker": None,
            "arquivos": {},
        })

    for origem in origens:
        dados_marker = parse_nome_lote(origem.nome)
        if dados_marker and dados_marker["pc"]:
            lote = obter_lote(dados_marker["prefixo_data"], slug_pc(dados_marker["pc"]))
            lote["marker"] = origem
            continue

        dados = parse_nome_captura(origem.nome)
        if not dados:
            continue
        pc = slug_pc(dados["pc"]) if dados["pc"] else pc_do_csv(origem, cliente)
        if not pc:
            continue
        lote = obter_lote(dados["prefixo_data"], pc)
        lote["arquivos"][dados["tipo"]] = origem

    for lote in lotes.values():
        if lote["marker"] is None and set(lote["arquivos"]) == {"HARDWARE", "PROCESSOS"}:
            lote["marker"] = "sintetico"
            lote["sintetico"] = True
    return lotes


def salvar_silver(nome, registros, colunas, cliente, config):
    conteudo = csv_para_bytes(registros, colunas)

    escrever_objeto(cliente, config["bucket"], chave_s3("silver", nome),
                    conteudo, "text/csv; charset=utf-8")


def processar_lote(lote, cliente, config):
    if lote["marker"] is None:
        return None
    if set(lote["arquivos"]) != {"HARDWARE", "PROCESSOS"}:
        print("lote incompleto ignorado:", lote["id"])
        return None

    relatorio = {
        "lote_id": lote["id"],
        "pc": lote["pc"],
        "processado_em": registrar_tempo(),
        "tipos": {},
    }

    for tipo in ("HARDWARE", "PROCESSOS"):
        origem = lote["arquivos"][tipo]
        texto = origem.ler_bytes(cliente).decode("utf-8-sig", errors="replace")
        registros = ler_csv_texto(texto)
        limpos, rejeitados = limpar_registros(registros, tipo)
        nome = f"{lote['prefixo_data']}_{lote['pc']}_LIMPEZA_{tipo}.csv"
        salvar_silver(nome, limpos, COLUNAS[tipo], cliente, config)
        relatorio["tipos"][tipo] = {
            "entradas": len(registros),
            "validas": len(limpos),
            "rejeitadas": rejeitados,
            "arquivo": nome,
        }

    return relatorio


def lambda_handler(event, context):
    config = configuracao_s3()
    origens, cliente = listar_origens()
    lotes = montar_lotes(origens, cliente)

    pendentes = [
        lote for lote in lotes.values()
        if lote["marker"] is not None
        and set(lote["arquivos"]) == {"HARDWARE", "PROCESSOS"}
    ]
    pendentes.sort(key=lambda lote: (lote["data_hora"], lote["id"]))

    # Cada relatório no S3 também identifica um lote já concluído.
    prefixo = chave_s3("silver", "qualidade/").rstrip("/") + "/"
    concluidos = set(listar_objetos(cliente, config["bucket"], prefixo))
    pendentes = [
        lote for lote in pendentes
        if f"{prefixo}{lote['id']}.json" not in concluidos
    ]

    if event.get("somente_ultimo") is True:
        pendentes = pendentes[-1:]

    processados = 0
    for lote in pendentes:
        relatorio = processar_lote(lote, cliente, config)
        if relatorio is None:
            continue

        escrever_objeto(
            cliente,
            config["bucket"],
            f"{prefixo}{lote['id']}.json",
            json_para_bytes(relatorio),
            "application/json",
        )
        processados += 1

    return {"lotes_processados": processados}
