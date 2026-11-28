#!/usr/bin/env python3  # permite executar diretamente em sistemas Unix; no Windows use python script.py
"""Gera capturas simuladas de hardware/processos para todas as torres do MySQL.

Criado no mesmo formato de `captura.py`, mas sem `psutil` e sem enviar S3:
- consulta `torre` + `PC_Industrial` no MySQL;
- gera capturas dos últimos 30 dias para cada torre;
- mantém `CABECALHO_HARDWARE` e `CABECALHO_PROCESSOS` exatamente;
- grava CSVs `utf-8-sig`, `;`, em `dados_simulados/`;
- usa seno/cosseno + ruído determinístico para todos os valores oscilantes.

Exemplo:
    python MonitOre-python/captura_simulada_torres.py
"""  # finaliza o docstring do módulo

from __future__ import annotations  # permite anotações de tipo modernas em Python 3.9+

import argparse  # lê argumentos da linha de comando
import csv  # escreve CSVs com cabeçalho, `;`, `utf-8-sig`
import math  # usa seno/cosseno para oscilação determinística
import os  # lê variáveis de ambiente `DB_*`/`MYSQL_*`
import random  # gera ruído determinístico por seed, sem aleatoriedade irreprodutível
import re  # sanitiza hostname para nome de arquivo
from datetime import datetime, timedelta  # calcula os últimos 30 dias e horários por rodada
from pathlib import Path  # cria pasta `dados_simulados` e caminhos portáveis

import mysql.connector  # driver MySQL (`mysql-connector-python`)

BASE_DIR = Path(__file__).resolve().parent  # pasta `MonitOre-python`
RAIZ = BASE_DIR.parent  # raiz do repositório, usada para `.env.dev`/`.env` e saída
DESTINO_PADRAO = RAIZ / "dados_simulados"  # pasta nova pedida para os CSVs simulados

CABECALHO_HARDWARE = [  # mesmos campos de `captura.CABECALHO_HARDWARE`, na mesma ordem
    "RODADA",  # número da rodada dentro da captura
    "PC_INDUSTRIAL",  # hostname/identificador do PC industrial da torre
    "DATA",  # data local `DD/MM/AAAA`
    "HORA",  # hora local `HH:MM:SS`
    "CPU_TOTAL_PCT",  # CPU total percentual oscilante
    "RAM_TOTAL_PCT",  # RAM total percentual oscilante
    "RAM_TOTAL_MB",  # RAM total em MB, com leve variação
    "DISCO_TOTAL_PCT",  # disco total percentual oscilante
    "QTD_PROCESSOS",  # quantidade de processos simulados nesta captura
]  # fecha lista `CABECALHO_HARDWARE`

CABECALHO_PROCESSOS = [  # mesmos campos de `captura.CABECALHO_PROCESSOS`, na mesma ordem
    "RODADA",  # número da rodada dentro da captura
    "PC_INDUSTRIAL",  # hostname/identificador do PC industrial da torre
    "DATA",  # data local `DD/MM/AAAA`
    "HORA",  # hora local `HH:MM:SS`
    "PID",  # PID simulado
    "PROCESSO",  # nome do processo simulado
    "PROC_CPU_ABSOLUTA_PCT",  # CPU absoluta do processo
    "PROC_CPU_GLOBAL_PCT",  # CPU global = absoluta / CPUs lógicas
    "PROC_RAM_PCT",  # percentual de RAM do processo
    "PROC_RAM_MB",  # RAM em MB do processo
]  # fecha lista `CABECALHO_PROCESSOS`

PROCESSOS_SIMULADOS = [  # nomes usados para preencher `PROCESSO`
    "python.exe",  # Python da captura/simulação
    "node.exe",  # API Node/Express
    "mysqld.exe",  # MySQL
    "MonitOre.exe",  # aplicação industrial simulada
    "java.exe",  # serviço auxiliar simulado
    "nginx.exe",  # servidor web simulado
    "redis-server.exe",  # cache simulado
    "fluent-bit.exe",  # coleta/log simulado
]  # fecha lista `PROCESSOS_SIMULADOS`


def carregar_env() -> None:  # carrega `.env.dev`/`.env` da raiz sem sobrescrever variáveis já definidas
    """Carrega `.env.dev`/`.env` da raiz sem sobrescrever variáveis já definidas."""  # documenta a função
    for nome in (".env.dev", ".env"):  # tenta `.env.dev` antes de `.env`
        caminho = RAIZ / nome  # caminho do arquivo de ambiente
        if not caminho.exists():  # ignora arquivo ausente
            continue  # vai para o próximo nome
        with caminho.open("r", encoding="utf-8") as arquivo:  # abre arquivo e fecha automaticamente
            for linha in arquivo:  # percorre linhas do `.env`
                texto = linha.strip()  # remove espaços/BOM externos
                if not texto or texto.startswith("#") or "=" not in texto:  # ignora vazios, comentários e sem `=`
                    continue  # vai para a próxima linha
                chave, valor = texto.split("=", 1)  # separa nome e valor na primeira `=`
                os.environ.setdefault(  # não sobrescreve ambiente já definido
                    chave.strip(),  # nome da variável
                    valor.strip().strip('"').strip("'"),  # remove aspas externas
                )  # encerra `setdefault`


def configuracao_banco() -> dict:  # monta configuração `mysql.connector.connect` a partir de `DB_*` ou `MYSQL_*`
    """Monta configuração `mysql.connector.connect` a partir de `DB_*` ou `MYSQL_*`."""  # documenta a função
    carregar_env()  # garante `.env.dev`/`.env` carregados antes de ler variáveis
    host = os.getenv("DB_HOST") or os.getenv("MYSQL_HOST")  # host MySQL
    user = os.getenv("DB_USER") or os.getenv("MYSQL_USER")  # usuário MySQL
    password = os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or ""  # senha; vazia se usuário sem senha
    database = os.getenv("DB_DATABASE") or os.getenv("MYSQL_DATABASE") or "monitore"  # banco; padrão `monitore`
    port = int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306")  # porta; padrão `3306`
    if not host:  # valida host obrigatório
        raise ValueError("configure DB_HOST ou MYSQL_HOST")  # impede conexão sem host
    if not user:  # valida usuário obrigatório
        raise ValueError("configure DB_USER ou MYSQL_USER")  # impede conexão sem usuário
    if not database:  # valida banco obrigatório
        raise ValueError("configure DB_DATABASE ou MYSQL_DATABASE")  # impede conexão sem banco
    return {  # retorna kwargs para `mysql.connector.connect`
        "host": host,  # host MySQL
        "port": port,  # porta MySQL
        "user": user,  # usuário MySQL
        "password": password,  # senha MySQL
        "database": database,  # schema `monitore`
    }  # encerra dicionário


def nome_seguro(texto: str, fallback: str) -> str:  # sanitiza texto para nome de arquivo/pasta
    """Sanitiza texto para nome de arquivo/pasta."""  # documenta a função
    limpo = re.sub(r"[^A-Za-z0-9_.-]+", "_", (texto or "").strip()).strip("._-")  # substitui caracteres inseguros
    return limpo or fallback  # retorna `fallback` se ficar vazio


def limitar(valor: float, minimo: float = 0.0, maximo: float = 100.0) -> float:  # limita percentual entre min/max
    """Limita percentual entre min/max."""  # documenta a função
    return round(max(minimo, min(maximo, valor)), 2)  # arredonda 2 casas e clampa


def consultar_torres(conexao) -> list[dict]:  # busca TODAS as torres, inclusive sem PC_Industrial
    """Busca todas as torres no MySQL, com LEFT JOIN em `PC_Industrial`."""  # documenta a função
    cursor = conexao.cursor(dictionary=True)  # retorna linhas como dicionários
    try:  # garante fechamento do cursor
        cursor.execute(  # executa SQL
            """
            SELECT
                t.id_torre,                    -- id da torre
                t.nome AS nome_torre,          -- nome da torre
                t.codigo,                      -- código da torre
                t.monitoramento_ativo,         -- não filtra; todas as torres entram
                p.id_pc_industrial,            -- id do PC, se existir
                p.hostname,                    -- hostname do PC, se existir
                p.nome AS nome_pc,             -- nome do PC, se existir
                p.status_operacional,          -- status do PC, se existir
                p.uuid                         -- UUID do PC, se existir
            FROM torre t
            LEFT JOIN PC_Industrial p
                ON p.fk_torre = t.id_torre
            ORDER BY t.id_torre
            """  # SQL multi-linha; comentários SQL ok porque não há interpolação
        )  # encerra `execute`
        return list(cursor.fetchall() or [])  # retorna todas as torres; lista vazia se banco sem torres
    finally:  # sempre executa
        cursor.close()  # fecha cursor


def identificador_torre(torre: dict) -> str:  # escolhe `PC_INDUSTRIAL` igual ao hostname real ou sintético
    """Escolhe `PC_INDUSTRIAL`: hostname real; se não houver PC, sintético por torre."""  # documenta a função
    id_torre = int(torre.get("id_torre") or 0)  # id numérico da torre
    hostname = str(torre.get("hostname") or "").strip()  # hostname de `PC_Industrial`
    codigo = str(torre.get("codigo") or "").strip()  # código da torre
    nome = str(torre.get("nome_torre") or "").strip()  # nome da torre
    return hostname or codigo or nome or f"torre_{id_torre}"  # prioriza hostname real; sintético só sem PC


def valores_oscilantes(torre: dict, captura_index: int, rodada: int, rng: random.Random) -> dict:  # calcula hardware oscilante
    """Calcula CPU/RAM/Disco/RAM_TOTAL_MB com seno/cosseno + ruído determinístico."""  # documenta a função
    id_torre = int(torre.get("id_torre") or 0)  # id da torre influencia fase/base
    fase = (captura_index * math.pi / 6.0) + (rodada - 1) * 0.19 + id_torre * 0.61803398875  # fase única
    base_cpu = 45.0 + (id_torre % 4) * 5.0  # CPU base varia por torre
    base_ram = 55.0 + (id_torre % 3) * 4.0  # RAM base varia por torre
    base_disco = 35.0 + (id_torre % 5) * 4.0  # disco base varia por torre
    ruído_cpu = rng.uniform(-2.5, 2.5)  # ruído determinístico de CPU
    ruído_ram = rng.uniform(-2.0, 2.0)  # ruído determinístico de RAM
    ruído_disco = rng.uniform(-1.5, 1.5)  # ruído determinístico de disco
    cpu = limitar(base_cpu + 18.0 * math.sin(fase) + 7.0 * math.cos(fase * 0.37) + ruído_cpu)  # CPU oscilante
    ram_pct = limitar(base_ram + 9.0 * math.cos(fase * 0.8) + 5.0 * math.sin(fase * 0.23) + ruído_ram)  # RAM oscilante
    disco = limitar(base_disco + 7.0 * math.sin(fase * 0.5 + 1.0) + 3.0 * math.cos(fase * 0.11) + ruído_disco)  # disco oscilante
    ram_total_mb_base = 16384.0 * (1.0 + (id_torre % 3) * 0.25)  # total de RAM sintético
    ram_total_mb = round(ram_total_mb_base * (1.0 + 0.005 * math.sin(fase)), 2)  # leve variação no total
    return {  # retorna métricas para montar linha hardware
        "CPU_TOTAL_PCT": cpu,  # CPU total
        "RAM_TOTAL_PCT": ram_pct,  # RAM total percentual
        "RAM_TOTAL_MB": ram_total_mb,  # RAM total MB
        "DISCO_TOTAL_PCT": disco,  # disco total percentual
        "fase": fase,  # fase interna para processos
        "id_torre": id_torre,  # id interno para seed
        "ram_total_mb": ram_total_mb,  # RAM total para `PROC_RAM_MB`
    }  # encerra dicionário


def gerar_processos(  # gera linhas `CABECALHO_PROCESSOS`
    *,  # keyword-only
    rodada: int,  # número da rodada
    identificador_pc: str,  # hostname/identificador
    data: str,  # data `DD/MM/AAAA`
    hora: str,  # hora `HH:MM:SS`
    metricas: dict,  # métricas oscilantes
    qtd_processos: int,  # quantidade de processos
    processadores_virtuais: int,  # CPUs lógicas para `PROC_CPU_GLOBAL_PCT`
    rng: random.Random,  # RNG determinístico
) -> list[list]:  # retorna lista de linhas para `csv.writer.writerows`
    """Gera linhas de `CABECALHO_PROCESSOS` com CPU/RAM oscilante por processo."""  # documenta a função
    linhas: list[list] = []  # acumula linhas
    fase = metricas["fase"]  # fase da captura
    id_torre = int(metricas["id_torre"])  # id da torre
    ram_total_mb = float(metricas["ram_total_mb"])  # RAM total sintética
    for indice in range(qtd_processos):  # uma linha por processo simulado
        nome_processo = PROCESSOS_SIMULADOS[(indice + rodada + id_torre) % len(PROCESSOS_SIMULADOS)]  # cicla nomes
        pid = 1000 + id_torre * 100 + indice + rodada  # PID sintético estável dentro da captura
        proc_cpu_absoluta = limitar(  # CPU absoluta do processo
            8.0 + 10.0 * math.sin(fase + indice * 0.8) + 4.0 * math.cos(fase * 0.5 + indice) + rng.uniform(-1.5, 1.5),  # oscilante
            0.0,  # mínimo
            100.0,  # máximo
        )  # encerra `limitar`
        proc_cpu_global = round(proc_cpu_absoluta / max(1, processadores_virtuais), 2)  # CPU global = absoluta / CPUs lógicas
        proc_ram_pct = limitar(1.0 + 3.0 * math.cos(fase + indice * 0.6) + 1.5 * math.sin(fase * 0.4 + indice) + rng.uniform(-0.4, 0.4), 0.0, 100.0)  # RAM % oscilante
        proc_ram_mb = round(ram_total_mb * proc_ram_pct / 100.0, 2)  # RAM MB = total * pct
        linhas.append([  # adiciona linha com `CABECALHO_PROCESSOS`
            rodada,  # `RODADA`
            identificador_pc,  # `PC_INDUSTRIAL`
            data,  # `DATA`
            hora,  # `HORA`
            pid,  # `PID`
            nome_processo,  # `PROCESSO`
            proc_cpu_absoluta,  # `PROC_CPU_ABSOLUTA_PCT`
            proc_cpu_global,  # `PROC_CPU_GLOBAL_PCT`
            proc_ram_pct,  # `PROC_RAM_PCT`
            proc_ram_mb,  # `PROC_RAM_MB`
        ])  # encerra `append`
    return linhas  # retorna linhas simuladas


def escrever_csv(caminho: Path, cabecalho: list[str], linhas: list[list]) -> None:  # escreve CSV no mesmo padrão de `captura.py`
    """Escreve CSV `utf-8-sig`, `;`, com cabeçalho."""  # documenta a função
    caminho.parent.mkdir(parents=True, exist_ok=True)  # cria pasta destino
    with caminho.open("w", newline="", encoding="utf-8-sig") as arquivo:  # abre/fecha arquivo; `utf-8-sig` como `captura.py`
        escritor = csv.writer(arquivo, delimiter=";")  # delimitador `;`
        escritor.writerow(cabecalho)  # escreve cabeçalho exato
        escritor.writerows(linhas)  # escreve todas as linhas


def gerar_para_torre(  # gera arquivos de uma torre
    *,  # keyword-only
    torre: dict,  # dicionário vindo de `consultar_torres`
    pasta_saida: Path,  # pasta `dados_simulados`
    dias: int,  # últimos N dias; padrão 30
    capturas_por_dia: int,  # capturas por dia
    rodadas_por_captura: int,  # rodadas por CSV; `RODADA` 1..N
    sem_processos: bool,  # se True não gera `CAPTURA_PROCESSOS`
    agora: datetime,  # instante final local
    processadores_virtuais: int,  # CPUs lógicas
) -> int:  # retorna quantidade de pares de arquivos gerados
    """Gera `CAPTURA_HARDWARE` + `CAPTURA_PROCESSOS` dos últimos `dias` para uma torre."""  # documenta a função
    id_torre = int(torre.get("id_torre") or 0)  # id da torre
    identificador_pc = identificador_torre(torre)  # `PC_INDUSTRIAL`
    hostname_seguro = nome_seguro(identificador_pc, f"torre_{id_torre}")  # nome seguro para arquivo
    inicio_dia = (agora - timedelta(days=dias - 1)).replace(hour=0, minute=0, second=0, microsecond=0)  # início do último N
    total_capturas = dias * capturas_por_dia  # total de timestamps por torre
    arquivos = 0  # contador de pares gerados
    for captura_index in range(total_capturas):  # percorre capturas dos últimos dias
        if capturas_por_dia == 1:  # uma captura por dia: preserva horário de `agora`, recua dias
            instante_captura = agora - timedelta(days=total_capturas - 1 - captura_index)  # últimos N dias inclusivos
        else:  # várias capturas por dia: distribui dentro do dia
            dia_offset = captura_index // capturas_por_dia  # dia relativo
            captura_no_dia = captura_index % capturas_por_dia  # posição dentro do dia
            dia_base = inicio_dia + timedelta(days=dia_offset)  # dia local
            segundos = int((captura_no_dia + 0.5) * 86400 / capturas_por_dia)  # spread dentro do dia
            instante_captura = dia_base + timedelta(seconds=segundos)  # timestamp simulado
        stamp = instante_captura.strftime("%d-%m-%Y_%H-%M-%S")  # mesmo formato local de `captura.py`
        linhas_hardware: list[list] = []  # acumula `CABECALHO_HARDWARE`
        linhas_processos: list[list] = []  # acumula `CABECALHO_PROCESSOS`
        rng = random.Random((id_torre << 32) ^ captura_index ^ 0x5EED)  # seed determinística por torre/captura
        for rodada in range(1, rodadas_por_captura + 1):  # `RODADA` como em `captura.py`
            instante_rodada = instante_captura + timedelta(seconds=(rodada - 1) * 10)  # `INTERVALO_SEGUNDOS=10` de `captura.py`
            data = instante_rodada.strftime("%d/%m/%Y")  # `DATA` local `DD/MM/AAAA`
            hora = instante_rodada.strftime("%H:%M:%S")  # `HORA` local `HH:MM:SS`
            metricas = valores_oscilantes(torre, captura_index, rodada, rng)  # calcula CPU/RAM/Disco
            qtd_processos = 5 + ((captura_index + id_torre + rodada) % 6)  # 5..10 processos por rodada
            linhas_processos_rodada = gerar_processos(  # gera `CAPTURA_PROCESSOS` da rodada
                rodada=rodada,  # `RODADA`
                identificador_pc=identificador_pc,  # `PC_INDUSTRIAL`
                data=data,  # `DATA`
                hora=hora,  # `HORA`
                metricas=metricas,  # fase/base
                qtd_processos=qtd_processos,  # quantidade
                processadores_virtuais=processadores_virtuais,  # CPUs lógicas
                rng=rng,  # mesmo RNG determinístico
            )  # encerra `gerar_processos`
            linhas_hardware.append([  # adiciona linha `CABECALHO_HARDWARE`
                rodada,  # `RODADA`
                identificador_pc,  # `PC_INDUSTRIAL`
                data,  # `DATA`
                hora,  # `HORA`
                metricas["CPU_TOTAL_PCT"],  # `CPU_TOTAL_PCT`
                metricas["RAM_TOTAL_PCT"],  # `RAM_TOTAL_PCT`
                metricas["RAM_TOTAL_MB"],  # `RAM_TOTAL_MB`
                metricas["DISCO_TOTAL_PCT"],  # `DISCO_TOTAL_PCT`
                len(linhas_processos_rodada),  # `QTD_PROCESSOS` = número de linhas processos
            ])  # encerra `append`
            linhas_processos.extend(linhas_processos_rodada)  # acumula processos da rodada
        nome_base = f"{hostname_seguro}_{stamp}"  # mesmo padrão `..._CAPTURA_*`, com prefixo por torre
        escrever_csv(pasta_saida / f"{nome_base}_CAPTURA_HARDWARE.csv", CABECALHO_HARDWARE, linhas_hardware)  # grava hardware
        if not sem_processos:  # por padrão grava processos como `captura.py`
            escrever_csv(pasta_saida / f"{nome_base}_CAPTURA_PROCESSOS.csv", CABECALHO_PROCESSOS, linhas_processos)  # grava processos
        arquivos += 1  # conta par de arquivos
    return arquivos  # retorna total gerado para torre


def main(argv: list[str] | None = None) -> int:  # ponto de entrada CLI
    """CLI: `python captura_simulada_torres.py [--dias 30] [--pasta-saida dados_simulados]`."""  # documenta a função
    parser = argparse.ArgumentParser(description="Simula capturas dos últimos N dias para todas as torres do MySQL")  # cria parser
    parser.add_argument("--dias", type=int, default=30, help="quantidade de dias; padrão 30")  # `--dias`
    parser.add_argument("--capturas-por-dia", type=int, default=1, help="capturas por dia por torre; padrão 1")  # `--capturas-por-dia`
    parser.add_argument("--rodadas-por-captura", type=int, default=1, help="linhas RODADA por CSV; padrão 1")  # `--rodadas-por-captura`
    parser.add_argument("--pasta-saida", type=Path, default=DESTINO_PADRAO, help="pasta de saída; padrão dados_simulados na raiz")  # `--pasta-saida`
    parser.add_argument("--sem-processos", action="store_true", help="não gera arquivos _CAPTURA_PROCESSOS.csv")  # `--sem-processos`
    args = parser.parse_args(argv)  # parse args
    if args.dias < 1:  # valida dias
        raise ValueError("--dias deve ser >= 1")  # impede intervalo vazio
    if args.capturas_por_dia < 1:  # valida capturas/dia
        raise ValueError("--capturas-por-dia deve ser >= 1")  # impede divisão por zero
    if args.rodadas_por_captura < 1:  # valida rodadas
        raise ValueError("--rodadas-por-captura deve ser >= 1")  # impede CSV só com cabeçalho
    pasta_saida = args.pasta_saida.expanduser().resolve()  # pasta absoluta
    pasta_saida.mkdir(parents=True, exist_ok=True)  # cria `dados_simulados`
    config = configuracao_banco()  # configuração MySQL
    conexao = mysql.connector.connect(**config)  # conecta
    try:  # garante fechamento
        torres = consultar_torres(conexao)  # todas as torres
    finally:  # sempre executa
        conexao.close()  # fecha conexão
    if not torres:  # sem torres
        print("nenhuma torre encontrada em `torre`")  # aviso
        return 0  # não gera arquivos
    agora = datetime.now().astimezone()  # instante final local com timezone
    processadores_virtuais = os.cpu_count() or 1  # `PROC_CPU_GLOBAL_PCT`; padrão 1
    total_arquivos = 0  # total de pares hardware+processos
    for torre in torres:  # percorre todas as torres
        gerados = gerar_para_torre(  # gera para torre
            torre=torre,  # torre
            pasta_saida=pasta_saida,  # pasta `dados_simulados`
            dias=args.dias,  # 30 dias
            capturas_por_dia=args.capturas_por_dia,  # default 1
            rodadas_por_captura=args.rodadas_por_captura,  # default 1
            sem_processos=args.sem_processos,  # default False
            agora=agora,  # mesmo `agora` para todas
            processadores_virtuais=processadores_virtuais,  # CPUs lógicas
        )  # encerra `gerar_para_torre`
        total_arquivos += gerados  # acumula
        print(f"torre {torre.get('id_torre')} · {identificador_torre(torre)} · {gerados} captura(s)")  # log por torre
    print(f"torres={len(torres)} · pares={total_arquivos} · pasta={pasta_saida}")  # resumo final
    return 0  # sucesso


if __name__ == "__main__":  # executa só quando chamado diretamente
    raise SystemExit(main())  # propaga código de saída
