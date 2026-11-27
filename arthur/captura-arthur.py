import argparse
import csv
import os
import re
import socket
import time
import unicodedata
from datetime import datetime
from pathlib import Path
import random

import psutil

from pipeline_config import (
    BASE_DIR,
    caminho_local,
    chave_s3,
    cliente_s3,
    configuracao_banco,
    configuracao_s3,
    configurar_inteiro,
    csv_para_bytes,
    escrever_objeto,
    formatar_data_hora_nome,
    json_para_bytes,
    nome_arquivo_captura,
    nome_arquivo_lote,
    parse_nome_captura,
    registrar_tempo,
    slug_pc,
)

CABECALHO_HARDWARE = [
    "RODADA",
    "PC_INDUSTRIAL",
    "DATA",
    "HORA",
    "CPU_TOTAL_PCT",
    "RAM_TOTAL_PCT",
    "RAM_TOTAL_MB",
    "DISCO_TOTAL_PCT",
    "QTD_PROCESSOS",
]

CABECALHO_PROCESSOS = [
    "RODADA",
    "PC_INDUSTRIAL",
    "DATA",
    "HORA",
    "PID",
    "PROCESSO",
    "PROC_CPU_ABSOLUTA_PCT",
    "PROC_CPU_GLOBAL_PCT",
    "PROC_RAM_PCT",
    "PROC_RAM_MB",
]




def normalizar_nome(nome):
    texto = unicodedata.normalize("NFD", str(nome or ""))
    texto = "".join(
        caractere
        for caractere in texto
        if unicodedata.category(caractere) != "Mn"
    )
    return texto.strip().upper()


def identificar_componentes(componentes_banco):
    componentes = set()
    for nome in componentes_banco:
        nome_normalizado = normalizar_nome(nome)
        if "CPU" in nome_normalizado or "PROCESSADOR" in nome_normalizado:
            componentes.add("CPU")
        elif "RAM" in nome_normalizado or "MEMORIA" in nome_normalizado:
            componentes.add("RAM")
        elif "DISCO" in nome_normalizado or "ARMAZENAMENTO" in nome_normalizado:
            componentes.add("DISCO")
    return componentes


def consultar_configuracao_pc(hostname):
    config = configuracao_banco()
    if not all([config["host"], config["user"], config["password"]]):
        raise ValueError(
            "configure MYSQL_HOST, MYSQL_USER e MYSQL_PASSWORD "
            "ou as variaveis DB_ equivalentes"
        )

    import mysql.connector

    conexao = mysql.connector.connect(**config)
    try:
        cursor = conexao.cursor(dictionary=True)
        cursor.execute(
            """
            SELECT id_pc_industrial, hostname
            FROM PC_Industrial
            WHERE hostname = %s
            """,
            (hostname,),
        )
        pc = cursor.fetchone()
        if pc is None:
            raise ValueError(f"hostname '{hostname}' nao encontrado na tabela PC_Industrial")

        cursor.execute(
            """
            SELECT c.nome
            FROM limite_alerta la
            INNER JOIN componente c ON c.id_componente = la.fk_componente
            WHERE la.fk_pc_industrial = %s
            """,
            (pc["id_pc_industrial"],),
        )
        nomes = [registro["nome"] for registro in cursor.fetchall()]
        cursor.close()
        componentes = identificar_componentes(nomes)
        if not componentes:
            raise ValueError("nenhum componente reconhecido esta configurado para este pc")
        return pc, componentes, nomes
    finally:
        conexao.close()


def obter_uso_disco():
    total = 0
    usado = 0
    montagens_vistas = set()

    for particao in psutil.disk_partitions(all=False):
        montagem = particao.mountpoint
        if montagem in montagens_vistas:
            continue
        montagens_vistas.add(montagem)
        try:
            uso = psutil.disk_usage(montagem)
        except (PermissionError, OSError):
            continue
        total += uso.total
        usado += uso.used

    if total == 0:
        return None
    return round((usado / total) * 100, 2)


def listar_handles_processos():
    try:
        return list(psutil.process_iter(["pid"]))
    except (psutil.Error, OSError):
        return []


def cpu_por_pid(processos):
    valores = {}
    for processo in processos:
        try:
            valores[processo.info["pid"]] = processo.cpu_percent(interval=None)
        except (psutil.Error, KeyError, AttributeError):
            continue
    return valores


def formatar_numero(valor):
    return "" if valor is None else round(valor, 2)


def coletar_processos(
    numero_rodada,
    identificador_pc,
    data,
    hora,
    processadores_virtuais,
    componentes,
    consumo_cpu,
):
    linhas = []
    campos = ["pid", "name", "memory_info", "memory_percent"]
    for processo in psutil.process_iter(campos):
        try:
            info = processo.info
            pid = info.get("pid")
            nome = info.get("name") or "Desconhecido"
            if pid is None or pid == 0 or normalizar_nome(nome) == "SYSTEM IDLE PROCESS":
                continue

            if "CPU" in componentes:
                cpu_absoluta = round(consumo_cpu.get(pid, 0.0), 2)
                cpu_global = round(min(cpu_absoluta / processadores_virtuais, 100.0), 2)
            else:
                cpu_absoluta = ""
                cpu_global = ""

            memoria = info.get("memory_info")
            if "RAM" in componentes:
                ram_mb = (
                    round(memoria.rss / (1024 * 1024), 2)
                    if memoria is not None
                    else ""
                )
                ram_pct = (
                    round(info.get("memory_percent") or 0.0, 2)
                    if info.get("memory_percent") is not None
                    else ""
                )
            else:
                ram_mb = ""
                ram_pct = ""

            linhas.append([
                numero_rodada,
                identificador_pc,
                data,
                hora,
                pid,
                nome,
                cpu_absoluta,
                cpu_global,
                ram_pct,
                ram_mb,
            ])
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue
    return linhas


class LoteCaptura:
    def __init__(self, identificador_pc):
        self.inicio = datetime.now().astimezone()
        self.prefixo_data = formatar_data_hora_nome(self.inicio)
        self.identificador_pc = identificador_pc
        self.pc_slug = slug_pc(identificador_pc)
        self.hardware = []
        self.processos = []
        self.rodadas = 0

    @property
    def nome_hardware(self):
        return nome_arquivo_captura(self.prefixo_data, self.pc_slug, "HARDWARE")

    @property
    def nome_processos(self):
        return nome_arquivo_captura(self.prefixo_data, self.pc_slug, "PROCESSOS")

    @property
    def nome_marker(self):
        return nome_arquivo_lote(self.prefixo_data, self.pc_slug)

    def adicionar(self, linha_hardware, linhas_processos):
        self.rodadas += 1
        self.hardware.append(linha_hardware)
        self.processos.extend(linhas_processos)

    def fechar(self, motivo="conclusao"):
        diretorio = caminho_local("bronze")
        diretorio.mkdir(parents=True, exist_ok=True)

        arquivos = {
            "hardware": (self.nome_hardware, CABECALHO_HARDWARE, self.hardware),
            "processos": (self.nome_processos, CABECALHO_PROCESSOS, self.processos),
        }
        conteudos = {}

        for tipo, (nome, colunas, registros) in arquivos.items():
            linhas = [[dict(zip(colunas, registro)) for registro in registros]]
            conteudo = csv_para_bytes(linhas[0], colunas)
            conteudos[tipo] = conteudo
            (diretorio / nome).write_bytes(conteudo)

        marker = {
            "lote_id": f"{self.prefixo_data}_{self.pc_slug}",
            "data_hora": self.prefixo_data,
            "pc": self.pc_slug,
            "hostname": self.identificador_pc,
            "rodadas": self.rodadas,
            "registros_hardware": len(self.hardware),
            "registros_processos": len(self.processos),
            "motivo": motivo,
            "criado_em": registrar_tempo(),
        }
        marker_bytes = json_para_bytes(marker)
        (diretorio / self.nome_marker).write_bytes(marker_bytes)

        config = configuracao_s3()
        cliente = None
        if config["bucket"]:
            cliente = cliente_s3()

        if cliente:
            for tipo, (nome, _, _) in arquivos.items():
                escrever_objeto(
                    cliente,
                    config["bucket"],
                    chave_s3("bronze", nome),
                    conteudos[tipo],
                    "text/csv; charset=utf-8",
                )
            escrever_objeto(
                cliente,
                config["bucket"],
                chave_s3("bronze", self.nome_marker),
                marker_bytes,
                "application/json",
            )

        print(
            f"lote {marker['lote_id']} fechado: "
            f"{len(self.hardware)} hardware, {len(self.processos)} processos"
        )
        return marker


def reenviar_pendentes():
    diretorio = caminho_local("bronze")
    if not diretorio.is_dir():
        return

    config = configuracao_s3()
    if not config["bucket"]:
        return

    cliente = cliente_s3()
    capturas = {}
    for caminho in sorted(diretorio.glob("*_CAPTURA_*.csv")):
        dados = parse_nome_captura(caminho.name)
        if not dados or not dados["pc"]:
            continue
        chave = f"{dados['prefixo_data']}_{dados['pc']}"
        capturas.setdefault(chave, {})[dados["tipo"]] = caminho

    for chave, arquivos in capturas.items():
        marker_nome = f"{chave}_LOTE_CONCLUIDO.json"
        marker_path = diretorio / marker_nome
        if marker_path.exists():
            continue
        if set(arquivos) != {"HARDWARE", "PROCESSOS"}:
            continue

        for tipo, caminho in arquivos.items():
            escrever_objeto(
                cliente,
                config["bucket"],
                chave_s3("bronze", caminho.name),
                caminho.read_bytes(),
                "text/csv; charset=utf-8",
            )

        marker = {
            "lote_id": chave,
            "data_hora": arquivos["HARDWARE"].name.split("_CAPTURA_")[0],
            "pc": chave.rsplit("_", 1)[-1],
            "reenviado_em": registrar_tempo(),
        }
        marker_bytes = json_para_bytes(marker)
        marker_path.write_bytes(marker_bytes)
        escrever_objeto(
            cliente,
            config["bucket"],
            chave_s3("bronze", marker_nome),
            marker_bytes,
            "application/json",
        )
        print("lote reenviado:", chave)


def main():
    parser = argparse.ArgumentParser(description="Captura continua MonitOre")
    parser.add_argument("--intervalo", type=int, default=None)
    parser.add_argument("--minutos-por-lote", type=int, default=None)
    parser.add_argument("--rodadas", type=int, default=None)
    parser.add_argument("--sem-s3", action="store_true")
    args = parser.parse_args()

    if args.sem_s3:
        os.environ["MONITORE_BUCKET"] = ""

    intervalo = args.intervalo or configurar_inteiro(
        "MONITORE_INTERVALO_SEGUNDOS", padrao=10
    )
    duracao_lote = (args.minutos_por_lote or configurar_inteiro(
        "MONITORE_LOTE_MINUTOS", padrao=10
    )) * 60

    identificador_pc = os.getenv("PC_HOSTNAME") or socket.gethostname().strip()
    if not identificador_pc:
        raise ValueError("nao foi possivel identificar o hostname")

    pc, componentes, nomes_banco = consultar_configuracao_pc(identificador_pc)
    processadores_virtuais = psutil.cpu_count(logical=True) or 1

    print("pc industrial:", pc["id_pc_industrial"])
    print("componentes:", ", ".join(sorted(componentes)))
    print("intervalo:", intervalo, "s | lote:", duracao_lote, "s")

    reenviar_pendentes()

    lote = LoteCaptura(identificador_pc)
    processos = listar_handles_processos()
    psutil.cpu_percent(interval=None)
    cpu_por_pid(processos)

    rodadas_totais = 0
    try:
        while args.rodadas is None or rodadas_totais < args.rodadas:
            inicio = time.monotonic()
            alvo = inicio + intervalo
            while time.monotonic() < alvo:
                time.sleep(min(0.25, max(0.0, alvo - time.monotonic())))

            agora = datetime.now().astimezone()
            data = agora.strftime("%d/%m/%Y")
            hora = agora.strftime("%H:%M:%S")

            cpu_total = round(psutil.cpu_percent(interval=None), 2) + random.randint(50, 80)  if "CPU" in componentes else ""
            processos = listar_handles_processos()
            consumos = cpu_por_pid(processos) if "CPU" in componentes else {}

            if "RAM" in componentes:
                memoria = psutil.virtual_memory()
                ram_pct = round(memoria.percent, 2) + random.randint(5, 25)
                ram_total_mb = round(memoria.total / (1024 * 1024), 2)
            else:
                ram_pct = ""
                ram_total_mb = ""

            disco = obter_uso_disco() if "DISCO" in componentes else ""

            linhas_processos = []
            if componentes.intersection({"CPU", "RAM"}):
                linhas_processos = coletar_processos(
                    lote.rodadas + 1,
                    identificador_pc,
                    data,
                    hora,
                    processadores_virtuais,
                    componentes,
                    consumos,
                )

            linha_hardware = [
                lote.rodadas + 1,
                identificador_pc,
                data,
                hora,
                cpu_total,
                ram_pct,
                ram_total_mb,
                disco,
                len(linhas_processos) if linhas_processos else "",
            ]
            lote.adicionar(linha_hardware, linhas_processos)
            rodadas_totais += 1

            print(
                f"rodada {rodadas_totais} | cpu: {cpu_total or '-'} | "
                f"ram: {ram_pct or '-'} | disco: {disco if disco is not None else '-'}"
            )

            lote_esgotado = (
                datetime.now().astimezone() - lote.inicio
            ).total_seconds() >= duracao_lote
            if lote_esgotado or (args.rodadas and rodadas_totais >= args.rodadas):
                lote.fechar("intervalo" if lote_esgotado else "teste")
                lote = LoteCaptura(identificador_pc)
                psutil.cpu_percent(interval=None)
                processos = listar_handles_processos()
                cpu_por_pid(processos)
    except KeyboardInterrupt:
        print("\ncaptura interrompida manualmente")
    finally:
        if lote.rodadas:
            lote.fechar("interrupcao")


if __name__ == "__main__":
    main()
