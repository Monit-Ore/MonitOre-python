#!/usr/bin/env python3
"""Gera CSVs fictícios de todas as torres, consultando limites reais no MySQL.

Consulta o MySQL, gera os CSVs na mesma pasta e, ao terminar, envia ao S3.
PC-GERDAU-02 não gera capturas. Não cria manifesto.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
import csv
from datetime import datetime, timedelta, timezone
import math
import os
from pathlib import Path
import random
import re
import unicodedata

BASE_DIR = Path(__file__).resolve().parent
DESTINO_PADRAO = BASE_DIR / "dados_simulados"
COMPONENTES = ("CPU", "RAM", "DISCO")
CABECALHO_HARDWARE = [
    "RODADA", "PC_INDUSTRIAL", "DATA", "HORA", "CPU_TOTAL_PCT",
    "RAM_TOTAL_PCT", "RAM_TOTAL_MB", "DISCO_TOTAL_PCT", "QTD_PROCESSOS",
]
CABECALHO_PROCESSOS = [
    "RODADA", "PC_INDUSTRIAL", "DATA", "HORA", "PID", "PROCESSO",
    "PROC_CPU_ABSOLUTA_PCT", "PROC_CPU_GLOBAL_PCT", "PROC_RAM_PCT", "PROC_RAM_MB",
]
PROCESSOS_SIMULADOS = (
    "supervisor_torre.exe", "controle_elevacao.exe", "telemetria.exe",
    "scada_gateway.exe", "data_logger.exe", "interface_operador.exe",
    "historico.exe", "backup_agent.exe",
)


def carregar_env(caminho=None):
    caminhos = [Path(caminho)] if caminho else [
        BASE_DIR / ".env.dev", BASE_DIR / ".env",
        BASE_DIR.parent / ".env.dev", BASE_DIR.parent / ".env",
    ]
    for arquivo in caminhos:
        if not arquivo.exists():
            if caminho:
                raise FileNotFoundError(f"Arquivo de ambiente ausente: {arquivo}")
            continue
        for linha in arquivo.read_text(encoding="utf-8-sig").splitlines():
            texto = linha.strip()
            if not texto or texto.startswith("#") or "=" not in texto:
                continue
            chave, valor = texto.removeprefix("export ").split("=", 1)
            os.environ.setdefault(chave.strip(), valor.strip().strip('\"').strip("'"))


def configuracao_banco():
    carregar_env()
    config = {
        "host": os.getenv("DB_HOST") or os.getenv("MYSQL_HOST"),
        "user": os.getenv("DB_USER") or os.getenv("MYSQL_USER"),
        "password": os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or "",
        "database": os.getenv("DB_DATABASE") or os.getenv("DB_NAME") or os.getenv("MYSQL_DATABASE") or "monitore",
        "port": int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306"),
        "connection_timeout": 15,
    }
    if not config["host"] or not config["user"]:
        raise ValueError("Configure DB_HOST e DB_USER (ou MYSQL_HOST e MYSQL_USER) no .env ou use --env CAMINHO.")
    return config


def identificar_componente(nome):
    texto = unicodedata.normalize("NFKD", str(nome or "")).encode("ascii", "ignore").decode().upper()
    aliases = {"CPU": ("CPU", "PROCESSADOR"), "RAM": ("RAM", "MEMORIA"),
               "DISCO": ("DISCO", "ARMAZENAMENTO", "SSD", "HDD")}
    return next((c for c, nomes in aliases.items() if any(n in texto for n in nomes)), None)


def consultar_torres(conexao):
    """Inclui torres inativas e sem PC; não inventa vínculos para a dashboard."""
    cursor = conexao.cursor(dictionary=True)
    try:
        cursor.execute("""
            SELECT t.id_torre, t.nome AS nome_torre, t.codigo,
                   t.monitoramento_ativo, t.fk_mineradora AS id_mineradora,
                   e.razao_social AS mineradora,
                   p.id_pc_industrial, p.hostname,
                   c.nome AS componente, la.atencao, la.critico
            FROM torre t
            LEFT JOIN empresa e ON e.id_empresa = t.fk_mineradora
            LEFT JOIN PC_Industrial p ON p.fk_torre = t.id_torre
            LEFT JOIN limite_alerta la ON la.fk_pc_industrial = p.id_pc_industrial
            LEFT JOIN componente c ON c.id_componente = la.fk_componente
            ORDER BY t.id_torre, p.id_pc_industrial
        """)
        registros = cursor.fetchall()
    finally:
        cursor.close()
    pcs, hostnames = {}, set()
    for registro in registros:
        chave = (registro["id_torre"], registro["id_pc_industrial"])
        if chave not in pcs:
            pc = {k: v for k, v in registro.items() if k not in ("componente", "atencao", "critico")}
            pc.update(limites={}, pendencias=[])
            hostname = str(pc.get("hostname") or "").strip()
            pc["hostname"] = hostname
            if not pc["id_pc_industrial"] or not hostname:
                pc["pendencias"].append("Sem PC industrial/hostname; impossível associar capturas à dashboard.")
            if hostname:
                if hostname.casefold() in hostnames:
                    raise ValueError(f"Hostname duplicado: {hostname}")
                hostnames.add(hostname.casefold())
            pcs[chave] = pc
        componente = identificar_componente(registro["componente"])
        if componente:
            atencao, critico = registro["atencao"], registro["critico"]
            if atencao is None or critico is None or not (0 < float(atencao) < float(critico) <= 100):
                raise ValueError(f"Limites inválidos: torre {chave[0]}/{componente}: {atencao}/{critico}")
            if componente in pcs[chave]["limites"]:
                raise ValueError(f"Limite duplicado: torre {chave[0]}/{componente}")
            pcs[chave]["limites"][componente] = (float(atencao), float(critico))
    for pc in pcs.values():
        if not pc["limites"]:
            pc["pendencias"].append("Sem limites reconhecidos de CPU/RAM/DISCO.")
    return list(pcs.values())


def identificador_torre(torre):
    return str(torre.get("hostname") or torre.get("codigo") or f"torre_{torre['id_torre']}").strip()


def distribuir_cenarios(torres):
    grupos = defaultdict(list)
    for torre in torres:
        if torre_excluida(torre):
            continue
        grupos[torre.get("id_mineradora")].append(torre)
    for grupo_index, (_, pcs) in enumerate(sorted(grupos.items(), key=lambda item: (item[0] is None, item[0] or 0))):
        pressao = ("ALTA", "MEDIA", "BAIXA")[grupo_index % 3]
        quantidade = math.ceil(len(pcs) * (0.80, 0.55, 0.25)[grupo_index % 3])
        for indice, pc in enumerate(sorted(pcs, key=lambda p: (p["id_torre"], p.get("id_pc_industrial") or 0))):
            elegiveis = [c for c in COMPONENTES if c in pc["limites"]]
            pc["perfil"] = {
                "pressao_mineradora": pressao,
                "cenario": ("PROGRESSIVO", "RECORRENTE", "RECUPERACAO")[indice % 3] if indice < quantidade else "NORMAL",
                "principal": elegiveis[indice % len(elegiveis)] if elegiveis else None,
                "inicio": 0.12 + 0.045 * (indice % 7) + (0.0, 0.18, 0.32)[grupo_index % 3],
            }


def nivel_planejado(perfil, componente, progresso):
    if componente != perfil["principal"] or perfil["cenario"] == "NORMAL":
        return "Normal", 0.0
    evolucao = (progresso - perfil["inicio"]) / 0.23
    if perfil["cenario"] == "RECORRENTE" and progresso >= perfil["inicio"]:
        fase = (progresso - perfil["inicio"]) % 0.28
        if fase >= 0.22:
            return "Normal", 0.0
        evolucao = fase / 0.09
    elif perfil["cenario"] == "RECUPERACAO" and progresso > 0.82:
        return "Normal", 0.0
    if evolucao < 0:
        return "Normal", max(0.0, 1 + evolucao)
    return ("Atenção", evolucao) if evolucao < 1 else ("Crítico", min(1.0, evolucao - 1))


def classificar(valor, limites):
    atencao, critico = limites
    return "Crítico" if valor >= critico else "Atenção" if valor >= atencao else "Normal"


def valores_oscilantes(torre, captura_index, rodada, rng, total_capturas=30):
    progresso = captura_index / max(1, total_capturas - 1)
    valores = {}
    for componente, (atencao, critico) in torre["limites"].items():
        nivel, etapa = nivel_planejado(torre["perfil"], componente, progresso)
        if nivel == "Normal":
            baixo, alto = atencao * 0.35, max(0, atencao - 0.01)
            alvo = atencao * (0.50 + 0.40 * etapa)
        elif nivel == "Atenção":
            baixo, alto = atencao, max(atencao, critico - 0.01)
            alvo = atencao + (critico - atencao) * (0.15 + 0.7 * etapa)
        else:
            baixo, alto = critico, 100
            alvo = critico + (100 - critico) * (0.20 + 0.60 * etapa)
        oscilacao = math.sin(captura_index * 0.8 + rodada * 0.17) + rng.uniform(-0.5, 0.5)
        valores[componente] = round(max(baixo, min(alto, alvo + oscilacao)), 2)
    id_pc = torre.get("id_pc_industrial") or torre["id_torre"]
    return {
        "CPU_TOTAL_PCT": valores.get("CPU", ""), "RAM_TOTAL_PCT": valores.get("RAM", ""),
        "DISCO_TOTAL_PCT": valores.get("DISCO", ""),
        "RAM_TOTAL_MB": (8192, 16384, 32768)[id_pc % 3] if "RAM" in valores else "",
        "valores": valores, "id_pc": id_pc, "limites": torre["limites"],
    }


def repartir(total, pesos):
    """Centésimos inteiros fazem a soma dos processos coincidir com o hardware."""
    centavos = round(total * 100)
    partes = [int(centavos * peso / sum(pesos)) for peso in pesos]
    for indice in range(centavos - sum(partes)):
        partes[indice % len(partes)] += 1
    return [parte / 100 for parte in partes]


def gerar_processos(*, rodada, identificador_pc, data, hora, metricas,
                    qtd_processos, processadores_virtuais, rng):
    valores = metricas["valores"]
    if not ({"CPU", "RAM"} & valores.keys()):
        return []
    # Controle concentra CPU; histórico e backup concentram RAM.
    cpu = repartir(valores["CPU"], [8, 5, 3, 2, 1, 1, 1, 1][:qtd_processos]) if "CPU" in valores else [""] * qtd_processos
    ram = repartir(valores["RAM"], [2, 1, 2, 2, 3, 2, 8, 5][:qtd_processos]) if "RAM" in valores else [""] * qtd_processos
    for componente, partes, dominante in (("CPU", cpu, 0), ("RAM", ram, min(6, qtd_processos - 1))):
        if componente not in valores:
            continue
        total = valores[componente]
        atencao = metricas["limites"][componente][0]
        if total >= atencao:
            # Um processo responsável acompanha o alerta do componente sem
            # ultrapassar o total. Os demais continuam com consumo residual.
            consumo = round(atencao + (total - atencao) * 0.85, 2)
            restantes = repartir(round(total - consumo, 2), [1] * (qtd_processos - 1)) if qtd_processos > 1 else []
            partes[:] = restantes[:dominante] + [consumo if qtd_processos > 1 else total] + restantes[dominante:]
    return [[
        rodada, identificador_pc, data, hora, 1000 + metricas["id_pc"] * 100 + i,
        PROCESSOS_SIMULADOS[i],
        round(cpu[i] * processadores_virtuais, 2) if "CPU" in valores else "",
        cpu[i], ram[i],
        round(metricas["RAM_TOTAL_MB"] * ram[i] / 100, 2) if "RAM" in valores else "",
    ] for i in range(qtd_processos)]


def abrir_csv(contexto, caminho, cabecalho):
    caminho.parent.mkdir(parents=True, exist_ok=True)
    arquivo = contexto.enter_context(caminho.open("x", newline="", encoding="utf-8-sig"))
    escritor = csv.writer(arquivo, delimiter=";")
    escritor.writerow(cabecalho)
    return escritor


def torre_excluida(torre):
    return identificador_torre(torre).casefold() == "pc-gerdau-02"


def criar_cliente_s3():
    import boto3
    return boto3.client("s3", region_name=os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION"))


def enviar_capturas_s3(pasta, resultados, bucket, cliente):
    """Envia só CSVs desta execução, depois que toda a geração terminou."""
    enviados, falhas = 0, 0
    for resultado in resultados:
        hostname = identificador_torre(resultado)
        if torre_excluida(resultado):
            continue
        if "/" in hostname or "\\" in hostname:
            raise ValueError(f"Hostname inválido para S3: {hostname}")
        # Processos precedem hardware, como na captura real do projeto.
        for tipo in ("processos", "hardware"):
            for nome in resultado["arquivos"][tipo]:
                caminho = pasta / nome
                try:
                    with caminho.open(encoding="utf-8-sig", newline="") as arquivo:
                        primeira = next(csv.DictReader(arquivo, delimiter=";"))
                    instante = datetime.strptime(
                        f"{primeira['DATA']} {primeira['HORA']}", "%d/%m/%Y %H:%M:%S"
                    ).replace(tzinfo=timezone(timedelta(hours=-3))).astimezone(timezone.utc)
                    # Sufixos e hostname na chave são usados pelas Lambdas.
                    chave = (f"bronze/{hostname}/{instante:%Y/%m/%d}/"
                             f"{hostname}_{pasta.name}_{instante:%Y%m%d-%H%M%S}_{tipo}.csv")
                    with caminho.open("rb") as arquivo:
                        cliente.put_object(Bucket=bucket, Key=chave, Body=arquivo,
                                           ContentType="text/csv", IfNoneMatch="*")
                    enviados += 1
                except Exception as erro:
                    falhas += 1
                    print(f"Falha ao enviar {nome}: {erro}. Arquivo local preservado.")
    print(f"S3: {enviados} CSVs enviados; {falhas} falhas.")
    return falhas == 0


def gerar_para_torre(*, torre, pasta_saida, dias, capturas_por_dia,
                    rodadas_por_captura, sem_processos, agora,
                    processadores_virtuais, semente=20261128):
    identificador = identificador_torre(torre)
    resumo = {"capturas": 0, "hardware": 0, "processos": 0, "por_dia": {},
              "arquivos": {"hardware": [], "processos": []}}
    if torre_excluida(torre) or torre["pendencias"]:
        return resumo
    # Usa as últimas horas completas: 30 dias = 720 blocos de uma hora.
    # Uma referência só com data inclui o dia inteiro (23:59:59).
    fim = (agora + timedelta(seconds=1)).replace(minute=0, second=0, microsecond=0)
    inicio = fim - timedelta(days=dias)
    segundos_bloco = 86400 / capturas_por_dia
    total = dias * capturas_por_dia
    for indice in range(total):
        instante = inicio + timedelta(seconds=round(indice * segundos_bloco))
        proximo = inicio + timedelta(seconds=round((indice + 1) * segundos_bloco))
        duracao_segundos = int((proximo - instante).total_seconds()) - 1
        rng = random.Random(f"{semente}:{torre['id_torre']}:{torre['id_pc_industrial']}:{indice}")
        hardware, processos = [], []
        for rodada in range(1, rodadas_por_captura + 1):
            deslocamento = round((rodada - 1) * duracao_segundos / max(1, rodadas_por_captura - 1))
            momento = instante + timedelta(seconds=deslocamento)
            data, hora = momento.strftime("%d/%m/%Y"), momento.strftime("%H:%M:%S")
            metricas = valores_oscilantes(torre, indice, rodada, rng, total)
            linhas = gerar_processos(
                rodada=rodada, identificador_pc=identificador, data=data, hora=hora,
                metricas=metricas, qtd_processos=8,
                processadores_virtuais=processadores_virtuais, rng=rng,
            )
            hardware.append([rodada, identificador, data, hora,
                             metricas["CPU_TOTAL_PCT"], metricas["RAM_TOTAL_PCT"],
                             metricas["RAM_TOTAL_MB"], metricas["DISCO_TOTAL_PCT"], len(linhas)])
            processos.extend(linhas)
            contagens = resumo["por_dia"].setdefault(momento.date().isoformat(), {})
            for componente, valor in metricas["valores"].items():
                contagem = contagens.setdefault(componente, {"Normal": 0, "Atenção": 0, "Crítico": 0})
                contagem[classificar(valor, torre["limites"][componente])] += 1
        hostname = re.sub(r"[^A-Za-z0-9_.-]+", "_", identificador).strip("._-") or "pc"
        nome = f"torre_{torre['id_torre']}_pc_{torre['id_pc_industrial']}_{hostname}_{instante:%d-%m-%Y_%H-%M-%S}"
        nome_hardware = f"{nome}_CAPTURA_HARDWARE.csv"
        with ExitStack() as contexto:
            abrir_csv(contexto, pasta_saida / nome_hardware, CABECALHO_HARDWARE).writerows(hardware)
            resumo["arquivos"]["hardware"].append(nome_hardware)
            if not sem_processos:
                nome_processos = f"{nome}_CAPTURA_PROCESSOS.csv"
                abrir_csv(contexto, pasta_saida / nome_processos, CABECALHO_PROCESSOS).writerows(processos)
                resumo["arquivos"]["processos"].append(nome_processos)
        resumo["capturas"] += 1
        resumo["hardware"] += len(hardware)
        resumo["processos"] += len(processos) if not sem_processos else 0
    return resumo


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", type=Path, help="caminho do .env do MySQL")
    parser.add_argument("--dias", type=int, default=30)
    parser.add_argument("--capturas-por-dia", type=int, default=24,
                        help="blocos por dia; padrão 24 (um CSV por hora por torre)")
    parser.add_argument("--rodadas-por-captura", type=int, default=50,
                        help="leituras distribuídas pelo bloco; padrão 50")
    parser.add_argument("--pasta-saida", type=Path, default=DESTINO_PADRAO)
    parser.add_argument("--sem-processos", action="store_true")
    parser.add_argument("--sem-s3", action="store_true", help="gera apenas os CSVs locais")
    parser.add_argument("--bucket", help="bucket de destino; padrão S3_BUCKET do .env")
    parser.add_argument("--data-referencia", help="YYYY-MM-DD ou YYYY-MM-DDTHH:MM:SS, hora local")
    parser.add_argument("--semente", type=int, default=20261128)
    args = parser.parse_args(argv)
    if min(args.dias, args.capturas_por_dia, args.rodadas_por_captura) < 1:
        parser.error("dias, capturas por dia e rodadas devem ser >= 1")
    if args.capturas_por_dia * args.rodadas_por_captura > 86400:
        parser.error("As leituras devem ter pelo menos um segundo de intervalo")
    referencia = datetime.fromisoformat(args.data_referencia) if args.data_referencia else datetime.now()
    if args.data_referencia and len(args.data_referencia) == 10:
        referencia = referencia.replace(hour=23, minute=59, second=59)
    if referencia.tzinfo is not None:
        parser.error("Informe referência em hora local, sem offset de fuso")
    carregar_env(args.env)
    config = configuracao_banco()
    bucket = args.bucket or os.getenv("S3_BUCKET")
    if not args.sem_s3 and not bucket:
        parser.error("Configure S3_BUCKET no .env ou use --bucket; para gerar só localmente, use --sem-s3")
    cliente_s3 = criar_cliente_s3() if not args.sem_s3 else None
    import mysql.connector
    conexao = mysql.connector.connect(**config)
    try:
        torres = consultar_torres(conexao)
    finally:
        conexao.close()
    if not torres:
        raise ValueError("Nenhuma torre encontrada no banco")
    distribuir_cenarios(torres)
    destino = args.pasta_saida.resolve() / datetime.now().strftime("simulacao_%Y%m%d_%H%M%S_%f")
    destino.mkdir(parents=True, exist_ok=False)
    resultados = []
    mineradoras = defaultdict(Counter)
    arquivos = {"hardware": [], "processos": []}
    for torre in torres:
        if torre_excluida(torre):
            print(f"Torre {torre['id_torre']} / {identificador_torre(torre)}: desativada; sem captura e sem envio.")
            continue
        nucleos = (4, 8, 12)[(torre.get("id_pc_industrial") or torre["id_torre"]) % 3]
        resumo = gerar_para_torre(
            torre=torre, pasta_saida=destino, sem_processos=args.sem_processos,
            dias=args.dias, capturas_por_dia=args.capturas_por_dia,
            rodadas_por_captura=args.rodadas_por_captura, agora=referencia,
            processadores_virtuais=nucleos, semente=args.semente,
        )
        for tipo, nomes in resumo["arquivos"].items():
            arquivos[tipo].extend(nomes)
        resultados.append({**torre, "nucleos_simulados": nucleos, **resumo})
        grupo = mineradoras[str(torre.get("id_mineradora"))]
        for componentes in resumo["por_dia"].values():
            for contagens in componentes.values():
                grupo.update(contagens)
        print(f"Torre {torre['id_torre']} / {identificador_torre(torre)}: {resumo['capturas']} capturas; {torre['perfil']['cenario']}")
        for pendencia in torre["pendencias"]:
            print(f"  PENDÊNCIA: {pendencia}")
    capturadas = len({r["id_torre"] for r in resultados if r["capturas"]})
    elegiveis = len({t["id_torre"] for t in torres if not torre_excluida(t)})
    print(f"Geração concluída: {capturadas}/{elegiveis} torres elegíveis. CSVs: {destino}")
    if not args.sem_s3 and not enviar_capturas_s3(destino, resultados, bucket, cliente_s3):
        return 1
    return 2 if any(t["pendencias"] for t in torres if not torre_excluida(t)) else 0


if __name__ == "__main__":
    raise SystemExit(main())
