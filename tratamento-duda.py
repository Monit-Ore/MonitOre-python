"""
Entrada: prata/*_LIMPEZA_HARDWARE.csv (gerados por limpeza_atualizada.py)
Saída: somente PANORAMA_TORRES.json e PANORAMA_ANALISE_COMPONENTES.json

Requisitos: pip install mysql-connector-python
"""

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime, date, timedelta
from getpass import getpass
import math
import os
from pathlib import Path
import statistics
import tempfile
import unicodedata

PASTA_BASE = Path(__file__).resolve().parent
PASTA_PRATA = PASTA_BASE / "prata"
PASTA_OURO = PASTA_BASE / "ouro"

COMPONENTES = ("CPU", "RAM", "DISCO")
CAMPOS_CAPTURA = {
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


def normalizar_componente(nome):
    texto = unicodedata.normalize("NFD", str(nome or ""))
    texto = "".join(c for c in texto if unicodedata.category(c) != "Mn").upper()
    for componente in COMPONENTES:
        if componente in texto:
            return componente
    return None


def parametros_mysql():
    host = os.getenv("MYSQL_HOST", "100.31.252.177").strip()
    usuario = os.getenv("MYSQL_USER", "root").strip()
    senha = os.getenv("MYSQL_PASSWORD", "urubu100").strip()
    return {
        "host": host,
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": usuario,
        "password": senha,
        "database": os.getenv("MYSQL_DATABASE", "monitore"),
        "connection_timeout": 10,
    }


def buscar_configuracoes_mysql():
    """Verifica cadastro, relacionamento e limites do banco antes de processar."""
    try:
        import mysql.connector
    except ImportError as erro:
        raise RuntimeError(
            "Dependência ausente: execute 'pip install mysql-connector-python'."
        ) from erro

    # LEFT JOIN inclui PCs sem limite para que sejam mostrados como SEM_DADOS.
    sql = """
        SELECT
            p.id_pc_industrial AS id_pc,
            p.hostname AS hostname,
            t.id_torre AS id_torre,
            t.nome AS nome_torre,
            t.monitoramento_ativo AS monitoramento_ativo,
            e.razao_social AS mineradora,
            c.nome AS componente,
            la.atencao AS limite_atencao,
            la.critico AS limite_critico
        FROM PC_Industrial AS p
        INNER JOIN torre AS t ON t.id_torre = p.fk_torre
        INNER JOIN empresa AS e ON e.id_empresa = t.fk_mineradora
        LEFT JOIN limite_alerta AS la
            ON la.fk_pc_industrial = p.id_pc_industrial
        LEFT JOIN componente AS c
            ON c.id_componente = la.fk_componente
        ORDER BY t.id_torre, p.id_pc_industrial
    """
    try:
        conexao = mysql.connector.connect(**parametros_mysql())
        try:
            cursor = conexao.cursor(dictionary=True)
            try:
                cursor.execute(sql)
                linhas = cursor.fetchall()
            finally:
                cursor.close()
        finally:
            conexao.close()
    except mysql.connector.Error as erro:
        raise ConnectionError(f"Erro ao consultar o MySQL: {erro}") from erro

    if not linhas:
        raise ValueError("O banco não possui PCs industriais cadastrados.")

    pcs = {}
    for item in linhas:
        hostname = str(item["hostname"] or "").strip().upper()
        if not hostname:
            raise ValueError("PC Industrial cadastrado no MySQL sem hostname.")
        if hostname not in pcs:
            pcs[hostname] = {
                "ID_PC": item["id_pc"],
                "PC_INDUSTRIAL": str(item["hostname"]).strip(),
                "ID_TORRE": item["id_torre"],
                "NOME_TORRE": item["nome_torre"],
                "MINERADORA": item["mineradora"],
                "MONITORAMENTO_ATIVO": int(item["monitoramento_ativo"] or 0),
                "LIMITES": {},
            }
        componente = normalizar_componente(item["componente"])
        if componente is None:
            continue
        if item["limite_atencao"] is None or item["limite_critico"] is None:
            raise ValueError(f"Limites não cadastrados para {hostname}/{componente}.")
        atencao = float(item["limite_atencao"])
        critico = float(item["limite_critico"])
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
                # Captura e tratamento rodam no fuso local do computador.
                dt = dt.astimezone().replace(tzinfo=None)
            return dt
        except ValueError:
            pass
    bruto = (registro.get("DATA") or "").strip() + " " + (registro.get("HORA") or "").strip()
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
        numero = float(str(valor).replace(",", "."))
    except ValueError:
        return None
    return numero if math.isfinite(numero) and 0 <= numero <= 100 else None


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


def classificar(valor, limite_atencao, limite_critico):
    if valor is None or limite_atencao is None or limite_critico is None:
        return "SEM_DADOS"
    if valor >= limite_critico:
        return "CRITICO"
    if valor >= limite_atencao:
        return "ATENCAO"
    return "NORMAL"


def regressao_inclinacao(medias):
    """Quatro médias, equidistantes; retorna inclinação em p.p./semana."""
    if len(medias) != 4 or any(media is None for media in medias):
        return None
    centro = statistics.mean(medias)
    return sum((x - 1.5) * (y - centro) for x, y in enumerate(medias)) / 5


def dias_ate_limite(ultima, limite, inclinacao):
    """Só informa futuro cruzamento do limite ainda não atingido."""
    if ultima is None or inclinacao is None or inclinacao <= 0 or ultima >= limite:
        return None
    dias = (limite - ultima) * 7 / inclinacao
    return dias if 0 < dias <= 15 else None


def avaliar_pressao(medias, limite, semana_alvo):
    """3 de 4 semanas com média >= atenção - 10 p.p.; sem imputar ausências."""
    anteriores = [medias.get(semana_alvo - timedelta(weeks=i)) for i in (3, 2, 1, 0)]
    if any(valor is None for valor in anteriores):
        return None
    return sum(valor >= limite - 10 for valor in anteriores) >= 3


def agregar_flags(flags):
    """Verdadeiro se algum; desconhecido se faltam dados para afirmar falso."""
    if any(v is True for v in flags):
        return True
    if any(v is None for v in flags):
        return None
    return False


def carregar_leituras(pasta_prata, pcs, referencia):
    """Lê hardware da Prata, sem precisar carregar arquivos de processos."""
    arquivos = sorted(pasta_prata.glob("*_LIMPEZA_HARDWARE.csv"))
    if not arquivos:
        raise FileNotFoundError(
            f"Nenhum *_LIMPEZA_HARDWARE.csv em {pasta_prata}. "
            "Execute limpeza_atualizada.py antes do tratamento."
        )

    # As quatro semanas anteriores e a semana atual bastam para os dois JSONs.
    primeira_semana = inicio_semana(referencia) - timedelta(weeks=4)
    valores = defaultdict(lambda: [0.0, 0])  # (hostname, componente, semana) -> soma, qtd
    ultimas = {}  # (hostname, componente) -> (data_hora, valor)
    vistos = set()
    ignorados = 0
    duplicados = 0
    lidos = 0

    for caminho in arquivos:
        with caminho.open("r", newline="", encoding="utf-8-sig") as arquivo:
            leitor = csv.DictReader(arquivo, delimiter=";")
            colunas = {col.strip() for col in (leitor.fieldnames or []) if col}
            obrigatorias = {"PC_INDUSTRIAL", "DATA", "HORA", *CAMPOS_CAPTURA.values()}
            if not obrigatorias.issubset(colunas):
                raise ValueError(
                    f"Cabeçalho incompatível em {caminho.name}: "
                    f"faltam {', '.join(sorted(obrigatorias - colunas))}."
                )
            for registro in leitor:
                lidos += 1
                if None in registro:
                    ignorados += 1
                    continue
                registro = {str(k).strip(): str(v or "").strip() for k, v in registro.items()}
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
                # Mesmo arquivo reprocessado não altera médias / contagens.
                chave = (
                    host, dt, registro.get("RODADA", ""),
                    *(registro.get(CAMPOS_CAPTURA[comp], "") for comp in COMPONENTES),
                )
                if chave in vistos:
                    duplicados += 1
                    continue
                vistos.add(chave)
                for componente, coluna in CAMPOS_CAPTURA.items():
                    if componente not in pcs[host]["LIMITES"]:
                        continue  # não inferir componente não configurado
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


def calcular_analises(pcs, medias, ultimas, referencia):
    semana_atual = inicio_semana(referencia)
    semanas_hist = [semana_atual - timedelta(weeks=i) for i in range(4, -1, -1)]

    linhas_componentes = []
    linhas_torres = []

    for host, pc in sorted(pcs.items(), key=lambda el: (el[1]["ID_TORRE"], el[0])):
        if not pc["MONITORAMENTO_ATIVO"]:
            continue
        basico = {
            "ID_TORRE": pc["ID_TORRE"], "NOME_TORRE": pc["NOME_TORRE"],
            "ID_PC": pc["ID_PC"], "PC_INDUSTRIAL": pc["PC_INDUSTRIAL"],
            "MINERADORA": pc["MINERADORA"],
        }
        por_componente = []
        for componente in COMPONENTES:
            if componente not in pc["LIMITES"]:
                continue
            atencao, critico = pc["LIMITES"][componente]
            semana_para_media = {
                semana: medias.get((host, componente, semana)) for semana in semanas_hist
            }
            anterior = [semana_para_media[semana_atual - timedelta(weeks=i)]
                        for i in (4, 3, 2, 1)]
            suficiente = all(v is not None for v in anterior)
            media_4 = statistics.mean(anterior) if suficiente else None
            media_atual = semana_para_media[semana_atual]
            delta = (media_atual - media_4) if suficiente and media_atual is not None else None
            crescimento = (
                (delta >= 10 and media_atual >= atencao - 10)
                if delta is not None else None
            )
            pressao = avaliar_pressao(semana_para_media, atencao, semana_atual)
            ultima = ultimas.get((host, componente))
            consumo = ultima[1] if ultima else None
            instante = ultima[0] if ultima else None
            status = classificar(consumo, atencao, critico)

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
                **basico, "COMPONENTE": componente,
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
            por_componente.append((componente, linha, instante, suficiente, crescimento, pressao,
                                   prev_atencao, prev_critico))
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

        # KPI de suficiência da TORRE exige os 3 componentes completos nas 4 semanas anteriores.
        suficiencia_torre = (
            len(por_componente) == 3 and all(item[3] for item in por_componente)
        )
        crescimento_torre = agregar_flags([item[4] for item in por_componente])
        pressao_torre = agregar_flags([item[5] for item in por_componente])
        previsto_atencao = any(item[6] for item in por_componente)
        previsto_critico = any(item[7] for item in por_componente)
        ultima_torre = max((item[2] for item in por_componente if item[2] is not None), default=None)
        prioridades = [item[1]["PRIORIDADE"] for item in por_componente if item[1]["PRIORIDADE"] != ""]
        linhas_torres.append({
            **basico, "MONITORAMENTO_ATIVO": 1,
            "STATUS_GERAL": status_torre,
            "ULTIMA_ATUALIZACAO": ultima_torre.isoformat(sep=" ") if ultima_torre else "",
            "DADOS_SUFICIENTES": fmt_flag(suficiencia_torre),
            "CRESCIMENTO_PREOCUPANTE": fmt_flag(crescimento_torre),
            "SOB_PRESSAO": fmt_flag(pressao_torre),
            "PREVISAO_ATENCAO_15D": fmt_flag(previsto_atencao),
            "PREVISAO_CRITICO_15D": fmt_flag(previsto_critico),
            "PREVISAO_ALERTA_15D": fmt_flag(previsto_atencao or previsto_critico),
            "NIVEL_PREVISTO": "CRITICO" if previsto_critico else "ATENCAO" if previsto_atencao else "",
            "PRIORIDADE_TORRE": min(prioridades) if prioridades else "",
        })

    # A ordem da tabela é CRÍTICO, ATENÇÃO, crítico previsto, atenção prevista, pressão/tendência.
    linhas_componentes.sort(key=lambda l: (
        int(l["PRIORIDADE"]) if l["PRIORIDADE"] != "" else 99,
        float(l["DIAS_ATE_CRITICO"] or l["DIAS_ATE_ATENCAO"] or "9999")
        if str(l["PRIORIDADE"]) in ("3", "4") else -float(l["ULTIMO_CONSUMO_PCT"] or 0),
        str(l["NOME_TORRE"]), str(l["COMPONENTE"]),
    ))
    # Apenas os dois arquivos consumidos pela dashboard atual.
    return {
        "PANORAMA_ANALISE_COMPONENTES.json": (COLUNAS_COMPONENTES, linhas_componentes),
        "PANORAMA_TORRES.json": (COLUNAS_TORRES, linhas_torres),
    }


# Tipos que o front-end deve receber como dados JSON, não como textos do CSV.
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


#.
def registro_para_json(registro, colunas):
    """Produz valores nativos: número, booleano, null, lista e texto Unicode."""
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


def gravar_ouro(saidas, pasta_ouro):
    """Gera só dois JSONs tipados na Ouro.

    Em falhas de cálculo, os arquivos anteriores não são alterados.
    Os temporários são escritos integralmente antes das substituições.
    """
    pasta_ouro.mkdir(parents=True, exist_ok=True)
    temporarios = {}
    try:
        for nome, (colunas, linhas) in saidas.items():
            dados_json = [registro_para_json(registro, colunas) for registro in linhas]
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=pasta_ouro,
                prefix="panorama_tmp_", suffix=".json", delete=False,
            ) as arquivo:
                temporarios[nome] = Path(arquivo.name)
                json.dump(dados_json, arquivo, ensure_ascii=False, indent=2,
                          allow_nan=False)
                arquivo.write("\n")
        for nome, temporario in temporarios.items():
            os.replace(temporario, pasta_ouro / nome)
            print(f"Gerado: ouro/{nome} ({len(saidas[nome][1])} registros)")

        # Evita que saídas da versão antiga permaneçam na pasta Ouro.
        # A remoção só ocorre depois de salvar os dois JSONs atuais.
        for nome_antigo in (
            "PANORAMA_HISTORICO_SEMANAL.json",
            "PANORAMA_EVOLUCAO_SEMANAL.json",
        ):
            arquivo_antigo = pasta_ouro / nome_antigo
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


def mostrar_kpis(saidas):
    torres = saidas["PANORAMA_TORRES.json"][1]
    print("\nKPIs da dashboard atual:")
    print("  Torres críticas:", sum(t["STATUS_GERAL"] == "CRITICO" for t in torres))
    print("  Torres em atenção:", sum(t["STATUS_GERAL"] == "ATENCAO" for t in torres))
    print("  Torres com previsão de alerta em até 15 dias:",
          sum(t["PREVISAO_ALERTA_15D"] == 1 for t in torres))
    print("  Total de torres ativas:", len(torres))
    print("  Torres com 4 semanas de histórico completo:",
          sum(t["DADOS_SUFICIENTES"] == 1 for t in torres))
    print("  Billing: não calculado aqui (exige custos/tarifas e orçamento).")


def executar(referencia=None, pasta_prata=PASTA_PRATA, pasta_ouro=PASTA_OURO,
             configuracoes=None):
    """configuracoes é fornecido apenas por testes; na execução normal consulta MySQL."""
    referencia = referencia or datetime.now()
    print("=" * 65)
    print("MONIT ORE — TRATAMENTO OURO / PANORAMA OPERACIONAL")
    print("Referência:", referencia.strftime("%d/%m/%Y %H:%M:%S"))
    print("=" * 65)
    pcs = configuracoes if configuracoes is not None else buscar_configuracoes_mysql()
    print(f"PCs cadastrados consultados no MySQL: {len(pcs)}")
    medias, ultimas = carregar_leituras(pasta_prata, pcs, referencia)
    saidas = calcular_analises(pcs, medias, ultimas, referencia)
    gravar_ouro(saidas, pasta_ouro)
    mostrar_kpis(saidas)
    return saidas

#.
def main():
    parser = argparse.ArgumentParser(description="Tratamento da ETL do Panorama Operacional")
    parser.add_argument("--data-referencia", default=None,
                        help="Para simulações: YYYY-MM-DD ou YYYY-MM-DDTHH:MM:SS")
    argumentos = parser.parse_args()
    referencia = None
    if argumentos.data_referencia:
        referencia = datetime.fromisoformat(argumentos.data_referencia)
        if len(argumentos.data_referencia) == 10:
            referencia = referencia.replace(hour=23, minute=59, second=59)
    try:
        executar(referencia=referencia)
    except (OSError, ValueError, ConnectionError, RuntimeError, csv.Error) as erro:
        print(f"\nERRO NO TRATAMENTO: {erro}")
        print("Os arquivos JSON anteriores da camada Ouro foram preservados.")
        raise SystemExit(1) from erro


if __name__ == "__main__":
    main()
