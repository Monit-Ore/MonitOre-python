"""Captura unificada do MonitOre.

Consolida, sem repetir métricas equivalentes, o que existia em:

- captura.py: captura real filtrada pelos componentes configurados no banco;
- captura-jeff.py: carga automática de .env e envio para bronze/ no S3;
- captura_teste.py: geração fictícia de 30 dias para demonstração;
- arthur/captura-arthur.py: opção de lotes e execução sem S3.

Modos:
- real (padrão): coleta hardware/processos reais, grava CSVs locais e opcionalmente
  envia o par para bronze/ no S3;
- simular: gera pares de CSVs fictícios compatíveis com o pipeline.
"""

import argparse
import csv
import json
import math
import os
from pathlib import Path
import random
import socket
import tempfile
import time
import unicodedata
from datetime import date, datetime, time as time_cls, timedelta, timezone

import psutil

BASE_DIR = Path(__file__).resolve().parent
COMPONENTES = ("CPU", "RAM", "DISCO")
CAMADAS = ("bronze", "silver", "gold")

TOTAL_REGISTROS_PADRAO = 50
INTERVALO_SEGUNDOS_PADRAO = 10
PROCESSOS_POR_RODADA_PADRAO = 12
SEMENTE_PADRAO = 20261125
DIAS_SIMULACAO = 30
BLOCOS_HORARIOS = (0, 6, 12, 18)
RODADAS_POR_BLOCO = 50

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

NOMES_PROCESSOS = (
    "supervisor_torre.exe",
    "controle_elevacao.exe",
    "telemetria.exe",
    "monitoramento.exe",
    "coletor_sensores.exe",
    "interface_operador.exe",
    "alarm_service.exe",
    "scada_gateway.exe",
    "data_logger.exe",
    "network_agent.exe",
    "watchdog.exe",
    "historico.exe",
    "relatorios.exe",
    "sincronizador.exe",
    "backup_agent.exe",
    "diagnostico.exe",
    "parametrizacao.exe",
    "servico_local.exe",
    "auditoria.exe",
    "processo_auxiliar.exe",
    "comunicacao.exe",
    "atualizacao.exe",
    "supervisao.exe",
    "controle_local.exe",
    "carga_planejada.exe",
    "cache_service.exe",
    "collector.exe",
    "status_monitor.exe",
    "rotina_manutencao.exe",
    "operador_sessao.exe",
)

CENARIOS_PADRAO = (
    ["NORMAL"] * 6
    + ["ATENCAO_ATUAL"] * 3
    + ["CRITICO_ATUAL"] * 2
    + ["PREVISAO_ATENCAO"] * 3
    + ["PREVISAO_CRITICO"] * 2
    + ["CRESCIMENTO_PREOCUPANTE"] * 2
    + ["PRESSAO_RECORRENTE"]
    + ["HISTORICO_INSUFICIENTE"]
)


def carregar_env():
    for nome in (".env.dev", ".env"):
        caminho = BASE_DIR.parent / nome
        if not caminho.exists():
            continue

        with caminho.open("r", encoding="utf-8") as arquivo:
            for linha in arquivo:
                texto = linha.strip()
                if not texto or texto.startswith("#") or "=" not in texto:
                    continue
                chave, valor = texto.split("=", 1)
                os.environ.setdefault(
                    chave.strip(),
                    valor.strip().strip('"').strip("'"),
                )


def configurar_banco():
    return {
        "host": os.getenv("DB_HOST") or os.getenv("MYSQL_HOST"),
        "port": int(os.getenv("DB_PORT") or os.getenv("MYSQL_PORT") or "3306"),
        "user": os.getenv("DB_USER") or os.getenv("MYSQL_USER"),
        "password": os.getenv("DB_PASSWORD") or os.getenv("MYSQL_PASSWORD") or "",
        "database": os.getenv("DB_DATABASE") or os.getenv("MYSQL_DATABASE") or os.getenv("DB_NAME") or "monitore",
        "connection_timeout": 10,
    }


def abrir_conexao_banco():
    try:
        import mysql.connector
    except ImportError as erro:
        raise RuntimeError(
            "Dependência ausente: instale mysql-connector-python."
        ) from erro

    config = configurar_banco()
    if not all((config["host"], config["user"], config["password"])):
        raise ValueError(
            "Configure DB_HOST, DB_USER e DB_PASSWORD "
            "(ou MYSQL_HOST, MYSQL_USER e MYSQL_PASSWORD)."
        )

    return mysql.connector.connect(**config)


def criar_cliente_s3():
    try:
        import boto3
    except ImportError as erro:
        raise RuntimeError("Dependência ausente: instale boto3.") from erro

    regiao = next(
        (valor.strip() for nome in ("AWS_REGION", "AWS_DEFAULT_REGION", "S3_REGION")
         if (valor := os.getenv(nome)) and valor.strip()),
        None,
    )
    if not regiao:
        regiao = (boto3.session.Session().region_name or "").strip()
    if not regiao:
        raise ValueError(
            "Regiao AWS nao configurada. Defina AWS_REGION com a regiao do bucket "
            "no .env.dev/.env ou no ambiente (exemplo: us-east-1). "
            "Para capturar apenas localmente, use --sem-s3."
        )
    parametros = {"region_name": regiao}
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
        from botocore.exceptions import ClientError
    except ImportError as erro:
        raise RuntimeError("Dependência ausente: instale botocore/boto3.") from erro

    try:
        cliente.head_object(Bucket=bucket, Key=chave)
        return True
    except ClientError as erro:
        codigo = erro.response.get("Error", {}).get("Code")
        if codigo in ("404", "NotFound", "NoSuchKey"):
            return False
        raise


def normalizar_nome(nome):
    texto = unicodedata.normalize("NFD", str(nome or ""))
    texto = "".join(
        caractere
        for caractere in texto
        if unicodedata.category(caractere) != "Mn"
    )
    return texto.strip().upper()


def identificar_componentes(nomes):
    componentes = set()
    for nome in nomes:
        nome_normalizado = normalizar_nome(nome)
        if "CPU" in nome_normalizado or "PROCESSADOR" in nome_normalizado:
            componentes.add("CPU")
        elif "RAM" in nome_normalizado or "MEMORIA" in nome_normalizado:
            componentes.add("RAM")
        elif "DISCO" in nome_normalizado or "ARMAZENAMENTO" in nome_normalizado:
            componentes.add("DISCO")
    return componentes


def chave_objeto(camada, hostname, instante=None, tipo=None, extensao="csv"):
    camada = str(camada or "").strip().lower()
    if camada not in CAMADAS:
        raise ValueError(f"camada invalida: {camada}")

    hostname = str(hostname or "").strip()
    if not hostname or "/" in hostname or "\\" in hostname:
        raise ValueError("hostname invalido")

    if instante is None:
        instante = datetime.now(timezone.utc)
    elif isinstance(instante, datetime):
        instante = (
            instante.replace(tzinfo=timezone.utc)
            if instante.tzinfo is None
            else instante.astimezone(timezone.utc)
        )
    else:
        instante = datetime.fromisoformat(
            str(instante).strip().replace("Z", "+00:00")
        ).astimezone(timezone.utc)

    sufixo = f"_{tipo}" if tipo else ""
    return (
        f"{camada}/{hostname}/{instante:%Y/%m/%d}/"
        f"{hostname}_{instante:%Y%m%d-%H%M%S}{sufixo}.{extensao}"
    )


def consultar_configuracao_pc(hostname):
    conexao = abrir_conexao_banco()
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
                    f"hostname '{hostname}' nao encontrado em PC_Industrial."
                )

            cursor.execute(
                """
                SELECT c.nome
                  FROM limite_alerta la
                  INNER JOIN componente c
                    ON c.id_componente = la.fk_componente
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
        raise ValueError(
            "Nenhum componente CPU/RAM/DISCO foi reconhecido para este PC."
        )

    return pc, componentes, nomes


def buscar_pcs_mysql():
    conexao = abrir_conexao_banco()
    try:
        cursor = conexao.cursor(dictionary=True)
        try:
            cursor.execute(
                """
                SELECT
                    p.id_pc_industrial AS id_pc,
                    p.hostname,
                    t.id_torre,
                    t.nome AS nome_torre,
                    t.monitoramento_ativo,
                    e.razao_social AS mineradora,
                    c.nome AS componente,
                    la.atencao AS limite_atencao,
                    la.critico AS limite_critico
                FROM PC_Industrial p
                INNER JOIN torre t ON t.id_torre = p.fk_torre
                INNER JOIN empresa e ON e.id_empresa = t.fk_mineradora
                LEFT JOIN limite_alerta la ON la.fk_pc_industrial = p.id_pc_industrial
                LEFT JOIN componente c ON c.id_componente = la.fk_componente
                ORDER BY t.id_torre, p.id_pc_industrial
                """
            )
            registros = cursor.fetchall()
        finally:
            cursor.close()
    finally:
        conexao.close()

    if not registros:
        raise ValueError("Nao foram encontrados PCs industriais no banco.")

    pcs = {}
    for registro in registros:
        hostname = str(registro["hostname"] or "").strip()
        if not hostname:
            raise ValueError("Existe um PC sem hostname no banco.")

        chave = hostname.upper()
        if chave not in pcs:
            pcs[chave] = {
                "id_pc": int(registro["id_pc"]),
                "hostname": hostname,
                "id_torre": int(registro["id_torre"]),
                "nome_torre": registro["nome_torre"],
                "mineradora": registro["mineradora"],
                "monitoramento_ativo": bool(registro["monitoramento_ativo"]),
                "limites": {},
            }

        componente = None
        nome_componente = normalizar_nome(registro.get("componente"))
        for candidato in COMPONENTES:
            if candidato in nome_componente:
                componente = candidato
                break

        if componente is None:
            continue

        if registro["limite_atencao"] is None or registro["limite_critico"] is None:
            raise ValueError(f"Limites incompletos para {hostname}/{componente}.")

        atencao = float(registro["limite_atencao"])
        critico = float(registro["limite_critico"])
        if not (0 <= atencao < critico <= 100):
            raise ValueError(
                f"Limites invalidos para {hostname}/{componente}: {atencao}/{critico}."
            )

        if componente in pcs[chave]["limites"]:
            raise ValueError(f"Componente duplicado: {hostname}/{componente}.")

        pcs[chave]["limites"][componente] = (atencao, critico)

    incompletos = [
        pc["hostname"]
        for pc in pcs.values()
        if set(pc["limites"]) != set(COMPONENTES)
    ]
    if incompletos:
        raise ValueError(
            "PCs sem CPU/RAM/DISCO e respectivos limites: "
            + ", ".join(incompletos)
        )

    return sorted(pcs.values(), key=lambda pc: (pc["id_torre"], pc["id_pc"]))


def obter_uso_disco():
    total = 0
    usado = 0
    dispositivos_vistos = set()

    for particao in psutil.disk_partitions(all=False):
        dispositivo = particao.device or particao.mountpoint
        if dispositivo in dispositivos_vistos:
            continue

        dispositivos_vistos.add(dispositivo)
        try:
            uso = psutil.disk_usage(particao.mountpoint)
        except (PermissionError, OSError):
            continue

        total += uso.total
        usado += uso.used

    return round((usado / total) * 100, 2) if total else 0.0


def aquecer_medicao_processos():
    for processo in psutil.process_iter(["pid"]):
        try:
            processo.cpu_percent(interval=None)
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue


def obter_processos_reais(rodada, hostname, data, hora, nucleos, componentes):
    linhas = []
    for processo in psutil.process_iter(["pid", "name", "memory_info", "memory_percent"]):
        try:
            info = processo.info
            pid = info["pid"]
            nome = info["name"] or "Desconhecido"

            if "CPU" in componentes:
                cpu_absoluta = round(processo.cpu_percent(interval=None) or 0.0, 2)
                cpu_global = round(cpu_absoluta / nucleos, 2)
            else:
                cpu_absoluta = ""
                cpu_global = ""

            if "RAM" in componentes:
                memoria = info["memory_info"]
                ram_mb = round(memoria.rss / 1048576, 2) if memoria else 0.0
                ram_pct = round(info["memory_percent"] or 0.0, 2)
            else:
                ram_mb = ""
                ram_pct = ""

            linhas.append(
                [
                    rodada,
                    hostname,
                    data,
                    hora,
                    pid,
                    nome,
                    cpu_absoluta,
                    cpu_global,
                    ram_pct,
                    ram_mb,
                ]
            )
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue
    return linhas


def enviar_para_bronze(hostname, instante, arquivo_processos, arquivo_hardware, bucket=None, cliente=None):
    bucket = bucket or os.getenv("S3_BUCKET")
    if not bucket:
        raise ValueError("S3_BUCKET nao configurado.")

    cliente = cliente or criar_cliente_s3()
    resultados = []

    for tipo, caminho in (("processos", arquivo_processos), ("hardware", arquivo_hardware)):
        chave = chave_objeto("bronze", hostname, instante, tipo=tipo)
        try:
            if objeto_existe(cliente, bucket, chave):
                print(f"objeto existente, arquivo local mantido: {chave}")
                resultados.append((chave, False))
                continue

            with open(caminho, "rb") as arquivo:
                cliente.put_object(
                    Bucket=bucket,
                    Key=chave,
                    Body=arquivo.read(),
                    ContentType="text/csv",
                    IfNoneMatch="*",
                )

            print(f"enviado para bronze: {chave}")
            resultados.append((chave, True))
        except Exception as erro:
            print(f"falha ao enviar {chave}: {erro}. arquivo local mantido: {caminho}")
            resultados.append((chave, False))

    return resultados


class LoteReal:
    def __init__(self, hostname, diretorio_saida, enviar_s3=False, bucket=None, cliente_s3=None):
        self.hostname = hostname
        self.diretorio_saida = Path(diretorio_saida).resolve()
        self.diretorio_saida.mkdir(parents=True, exist_ok=True)
        self.enviar_s3 = enviar_s3
        self.bucket = bucket
        self.cliente_s3 = cliente_s3
        self.instante_utc = datetime.now(timezone.utc)
        self.prefixo_local = datetime.now().strftime("%d-%m-%Y_%H-%M-%S")
        self.rodadas = 0

        self.arquivo_hardware = self.diretorio_saida / f"{self.prefixo_local}_CAPTURA_HARDWARE.csv"
        self.arquivo_processos = self.diretorio_saida / f"{self.prefixo_local}_CAPTURA_PROCESSOS.csv"

        self._handle_hw = self.arquivo_hardware.open("w", newline="", encoding="utf-8-sig")
        self._handle_proc = self.arquivo_processos.open("w", newline="", encoding="utf-8-sig")
        self._writer_hw = csv.writer(self._handle_hw, delimiter=";")
        self._writer_proc = csv.writer(self._handle_proc, delimiter=";")
        self._writer_hw.writerow(CABECALHO_HARDWARE)
        self._writer_proc.writerow(CABECALHO_PROCESSOS)

    def adicionar(self, linha_hardware, linhas_processos):
        self.rodadas += 1
        self._writer_hw.writerow(linha_hardware)
        self._writer_proc.writerows(linhas_processos)
        self._handle_hw.flush()
        self._handle_proc.flush()

    def fechar(self):
        self._handle_hw.close()
        self._handle_proc.close()

        resultados = []
        if self.enviar_s3:
            resultados = enviar_para_bronze(
                self.hostname,
                self.instante_utc,
                str(self.arquivo_processos),
                str(self.arquivo_hardware),
                bucket=self.bucket,
                cliente=self.cliente_s3,
            )

        return {
            "hardware": str(self.arquivo_hardware),
            "processos": str(self.arquivo_processos),
            "rodadas": self.rodadas,
            "s3": resultados,
        }


def executar_captura_real(args):
    hostname = str(args.hostname or socket.gethostname()).strip()
    if not hostname:
        raise ValueError("Nao foi possivel identificar o hostname.")

    bucket = (args.bucket or "").strip() or (os.getenv("S3_BUCKET") or "").strip()
    if not args.sem_s3 and not bucket:
        raise ValueError(
            "Bucket de destino nao configurado. Defina S3_BUCKET no .env.dev/.env "
            "ou no ambiente, ou informe --bucket NOME_DO_BUCKET. "
            "Use apenas o nome, sem s3:// e sem /bronze. "
            "Para capturar apenas localmente, use --sem-s3."
        )
    pc, componentes, nomes_banco = consultar_configuracao_pc(hostname)
    cliente_s3 = None if args.sem_s3 else criar_cliente_s3()

    print("=" * 60)
    print("MONITORE - CAPTURA REAL UNIFICADA")
    print("=" * 60)
    print(f"hostname: {hostname} | PC: {pc['id_pc_industrial']}")
    print(f"componentes: {sorted(componentes)} ({nomes_banco})")

    nucleos = psutil.cpu_count(logical=True) or 1
    if "CPU" in componentes:
        psutil.cpu_percent(interval=None)
        aquecer_medicao_processos()

    lote = LoteReal(
        hostname=hostname,
        diretorio_saida=args.saida,
        enviar_s3=not args.sem_s3,
        bucket=bucket,
        cliente_s3=cliente_s3,
    )
    resumos = []

    try:
        for _ in range(args.rodadas):
            rodada = lote.rodadas + 1
            agora = datetime.now()
            data = agora.strftime("%d/%m/%Y")
            hora = agora.strftime("%H:%M:%S")

            if "CPU" in componentes:
                cpu_total = round(psutil.cpu_percent(interval=1), 2)
            else:
                cpu_total = ""
                time.sleep(1)

            if "RAM" in componentes:
                memoria = psutil.virtual_memory()
                ram_pct = round(memoria.percent, 2)
                ram_total_mb = round(memoria.total / 1048576, 2)
            else:
                ram_pct = ""
                ram_total_mb = ""

            disco_pct = obter_uso_disco() if "DISCO" in componentes else ""

            if componentes.intersection({"CPU", "RAM"}):
                linhas_processos = obter_processos_reais(
                    rodada,
                    hostname,
                    data,
                    hora,
                    nucleos,
                    componentes,
                )
                qtd_processos = len(linhas_processos)
            else:
                linhas_processos = []
                qtd_processos = ""

            lote.adicionar(
                [
                    rodada,
                    hostname,
                    data,
                    hora,
                    cpu_total,
                    ram_pct,
                    ram_total_mb,
                    disco_pct,
                    qtd_processos,
                ],
                linhas_processos,
            )

            print(
                f"rodada {rodada}/{args.rodadas} | "
                f"cpu: {cpu_total if cpu_total != '' else '-'} | "
                f"ram: {ram_pct if ram_pct != '' else '-'} | "
                f"disco: {disco_pct if disco_pct != '' else '-'} | "
                f"processos: {len(linhas_processos)}"
            )

            lote_cheio = (
                args.minutos_por_lote
                and args.minutos_por_lote > 0
                and (datetime.now(timezone.utc) - lote.instante_utc).total_seconds() >= args.minutos_por_lote * 60
            )
            ultima_rodada = rodada >= args.rodadas

            if lote_cheio and not ultima_rodada:
                resumos.append(lote.fechar())
                lote = LoteReal(
                    hostname=hostname,
                    diretorio_saida=args.saida,
                    enviar_s3=not args.sem_s3,
                    bucket=bucket,
                    cliente_s3=cliente_s3,
                )

            if not ultima_rodada and args.intervalo > 0:
                time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\ncaptura interrompida manualmente")
    finally:
        if lote.rodadas:
            resumos.append(lote.fechar())

    print("=" * 60)
    for resumo in resumos:
        print(f"hardware: {resumo['hardware']}")
        print(f"processos: {resumo['processos']}")
        for chave, enviado in resumo["s3"]:
            print(f"bronze: {chave} -> {'enviado' if enviado else 'mantido localmente'}")
    print("=" * 60)
    return resumos


def inicio_semana(dia):
    return dia - timedelta(days=dia.weekday())


def limitar(valor, minimo=0.0, maximo=100.0):
    return max(minimo, min(maximo, valor))


def alvos_semanais(cenario, componente, principal, atencao, critico, offset, dia):
    base_segura = atencao * {"CPU": 0.53, "RAM": 0.60, "DISCO": 0.48}[componente]
    flutuacao = min(1.7, atencao * 0.025) * math.sin(dia.toordinal() / 8.7 + len(componente))

    if componente != principal:
        return limitar(base_segura + flutuacao, 0, max(0, atencao - 2.0))

    if cenario in ("NORMAL", "HISTORICO_INSUFICIENTE"):
        return limitar(base_segura + flutuacao, 0, max(0, atencao - 2.0))

    if cenario == "ATENCAO_ATUAL":
        alvo = atencao * 0.77 + flutuacao if offset <= -6 else atencao + min((critico - atencao) * 0.32, 3.5)
        return limitar(alvo, 0, max(0, critico - 0.25))

    if cenario == "CRITICO_ATUAL":
        alvo = atencao * 0.8 + flutuacao if offset <= -7 else critico + min(max(1.6, (100 - critico) * 0.36), 4.5)
        return limitar(alvo, 0, 100)

    if cenario == "PREVISAO_ATENCAO":
        falta = min(9.0, max(3.0, atencao * 0.09))
        ultimo = max(0.5, atencao - falta)
        passo = falta * 7.0 / 10.0
        return limitar(ultimo + passo * min(offset, 0), 0, max(0, atencao - 0.5))

    if cenario == "PREVISAO_CRITICO":
        falta_atencao = min(3.0, max(0.8, atencao * 0.025))
        ultimo = max(0.5, atencao - falta_atencao)
        passo = max(0.1, (critico - ultimo) * 7.0 / 10.5)
        return limitar(ultimo + passo * min(offset, 0), 0, max(0, atencao - 0.35))

    if cenario == "CRESCIMENTO_PREOCUPANTE":
        historico = {-4: atencao - 20.0, -3: atencao - 19.0, -2: atencao - 18.5, -1: atencao - 18.0}
        alvo = atencao - 4.0 if offset == 0 else historico.get(offset, atencao - 21.0 + flutuacao)
        return limitar(alvo, 0, max(0, atencao - 0.5))

    if cenario == "PRESSAO_RECORRENTE":
        historico = {-4: atencao - 18, -3: atencao - 7, -2: atencao - 6, -1: atencao - 27, 0: atencao - 6}
        return limitar(historico.get(offset, atencao - 15 + flutuacao), 0, max(0, atencao - 0.5))

    raise ValueError(f"Cenario desconhecido: {cenario}")


def medir_simulado(pc, perfil, instante, rodada, gerador, processos_por_rodada):
    offset = (inicio_semana(instante.date()) - perfil["semana_atual"]).days // 7
    valores = {}

    for componente in COMPONENTES:
        atencao, critico = pc["limites"][componente]
        alvo = alvos_semanais(
            perfil["cenario"],
            componente,
            perfil["principal"],
            atencao,
            critico,
            offset,
            instante.date(),
        )
        horario = instante.hour + instante.minute / 60
        amplitude = min(1.25, atencao * 0.014)
        ciclo = amplitude * math.sin((horario / 24) * 2 * math.pi + 0.8 * COMPONENTES.index(componente))
        ruido = gerador.gauss(0, min(0.65, atencao * 0.008))
        resultado = alvo + ciclo + ruido

        if perfil["cenario"] == "NORMAL" and componente == "CPU" and gerador.random() < 0.001:
            resultado += atencao * 0.38

        if componente == perfil["principal"]:
            if perfil["cenario"] in (
                "PREVISAO_ATENCAO",
                "PREVISAO_CRITICO",
                "CRESCIMENTO_PREOCUPANTE",
                "PRESSAO_RECORRENTE",
            ):
                resultado = min(resultado, atencao - 0.35)
            if perfil["cenario"] == "ATENCAO_ATUAL" and offset >= -6:
                resultado = limitar(resultado, atencao + min(0.15, (critico - atencao) / 3), critico - min(0.1, (critico - atencao) / 3))
            if perfil["cenario"] == "CRITICO_ATUAL" and offset >= -7:
                resultado = max(resultado, critico)
        else:
            resultado = min(resultado, max(0, atencao - 0.25))

        valores[componente] = round(limitar(resultado), 2)

    ram_total_mb = (8192.0, 16384.0, 32768.0)[pc["id_pc"] % 3]
    linha_hardware = [
        rodada,
        pc["hostname"],
        instante.strftime("%d/%m/%Y"),
        instante.strftime("%H:%M:%S"),
        valores["CPU"],
        valores["RAM"],
        ram_total_mb,
        valores["DISCO"],
        processos_por_rodada,
    ]
    return linha_hardware, valores, ram_total_mb


def gerar_linhas_processos_sinteticos(pc, instante, rodada, valores, ram_total_mb, processos_por_rodada, gerador):
    quantidade = processos_por_rodada
    nucleos = (4, 8, 12)[pc["id_pc"] % 3]
    pesos_cpu = [gerador.gammavariate(1.3, 1.0) for _ in range(quantidade)]
    pesos_ram = [gerador.gammavariate(1.5, 1.0) for _ in range(quantidade)]
    soma_cpu = sum(pesos_cpu)
    soma_ram = sum(pesos_ram)
    cpu_detalhada = valores["CPU"] * 0.78
    ram_detalhada = valores["RAM"] * 0.80
    data = instante.strftime("%d/%m/%Y")
    hora = instante.strftime("%H:%M:%S")

    for indice in range(quantidade):
        global_cpu = cpu_detalhada * pesos_cpu[indice] / soma_cpu
        cpu_absoluta = global_cpu * nucleos
        ram_pct = ram_detalhada * pesos_ram[indice] / soma_ram
        ram_mb = ram_total_mb * ram_pct / 100
        pid = 1000 + pc["id_pc"] * 1000 + indice * 7

        yield [
            rodada,
            pc["hostname"],
            data,
            hora,
            pid,
            NOMES_PROCESSOS[indice],
            round(cpu_absoluta, 2),
            round(global_cpu, 2),
            round(ram_pct, 2),
            round(ram_mb, 2),
        ]


def distribuir_cenarios(pcs, referencia):
    semana_atual = inicio_semana(referencia.date())
    perfis = {}
    for indice, pc in enumerate(pcs):
        perfis[pc["hostname"].upper()] = {
            "cenario": CENARIOS_PADRAO[indice % len(CENARIOS_PADRAO)],
            "principal": COMPONENTES[indice % len(COMPONENTES)],
            "semana_atual": semana_atual,
        }
    return perfis


def gerar_simulacao(args):
    if not 1 <= args.processos <= len(NOMES_PROCESSOS):
        raise ValueError(f"--processos deve estar entre 1 e {len(NOMES_PROCESSOS)}.")

    if args.data_referencia:
        referencia = datetime.fromisoformat(args.data_referencia)
        if len(args.data_referencia) == 10:
            referencia = referencia.replace(hour=23, minute=59, second=59)
    else:
        referencia = datetime.now()

    if referencia.tzinfo is not None:
        raise ValueError("Use data de referencia sem timezone na simulacao.")

    pcs = buscar_pcs_mysql()
    destino = Path(args.destino).resolve()
    destino.mkdir(parents=True, exist_ok=True)
    perfis = distribuir_cenarios(pcs, referencia)
    gerador = random.Random(args.semente)

    inicio = referencia.date() - timedelta(days=DIAS_SIMULACAO - 1)
    datas = [inicio + timedelta(days=indice) for indice in range(DIAS_SIMULACAO)]
    nomes = [
        (
            f"SIMULACAO_{dia.isoformat()}_CAPTURA_HARDWARE.csv",
            f"SIMULACAO_{dia.isoformat()}_CAPTURA_PROCESSOS.csv",
        )
        for dia in datas
    ]

    existentes = [
        nome
        for par in nomes
        for nome in par
        if (destino / nome).exists()
    ]
    if existentes and not args.sobrescrever:
        raise FileExistsError(
            f"Encontrados {len(existentes)} arquivos simulados em {destino}. "
            "Use --sobrescrever para refazer apenas esta simulacao."
        )

    total_hw = 0
    total_proc = 0

    for indice_dia, (dia, par_nomes) in enumerate(zip(datas, nomes), 1):
        temporarios = []
        linhas_hw = 0
        linhas_proc = 0
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                newline="",
                encoding="utf-8-sig",
                dir=destino,
                prefix="simulacao_hw_",
                suffix=".csv",
                delete=False,
            ) as arquivo_hw, tempfile.NamedTemporaryFile(
                mode="w",
                newline="",
                encoding="utf-8-sig",
                dir=destino,
                prefix="simulacao_proc_",
                suffix=".csv",
                delete=False,
            ) as arquivo_proc:
                temporarios = [Path(arquivo_hw.name), Path(arquivo_proc.name)]
                writer_hw = csv.writer(arquivo_hw, delimiter=";")
                writer_proc = csv.writer(arquivo_proc, delimiter=";")
                writer_hw.writerow(CABECALHO_HARDWARE)
                writer_proc.writerow(CABECALHO_PROCESSOS)

                for hora_bloco in BLOCOS_HORARIOS:
                    inicio_bloco = datetime.combine(dia, time_cls(hour=hora_bloco))
                    fim_bloco = inicio_bloco + timedelta(
                        seconds=(RODADAS_POR_BLOCO - 1) * INTERVALO_SEGUNDOS_PADRAO
                    )
                    if fim_bloco > referencia:
                        continue

                    for pc in pcs:
                        perfil = perfis[pc["hostname"].upper()]
                        if perfil["cenario"] == "HISTORICO_INSUFICIENTE":
                            if inicio_semana(dia) < perfil["semana_atual"] - timedelta(weeks=1):
                                continue

                        for rodada in range(1, RODADAS_POR_BLOCO + 1):
                            instante = inicio_bloco + timedelta(
                                seconds=(rodada - 1) * INTERVALO_SEGUNDOS_PADRAO
                            )
                            linha_hw, valores, ram_total_mb = medir_simulado(
                                pc,
                                perfil,
                                instante,
                                rodada,
                                gerador,
                                args.processos,
                            )
                            writer_hw.writerow(linha_hw)
                            linhas_hw += 1

                            for linha_proc in gerar_linhas_processos_sinteticos(
                                pc,
                                instante,
                                rodada,
                                valores,
                                ram_total_mb,
                                args.processos,
                                gerador,
                            ):
                                writer_proc.writerow(linha_proc)
                                linhas_proc += 1

            for temporario, nome_final in zip(temporarios, par_nomes):
                os.replace(temporario, destino / nome_final)
        finally:
            for temporario in temporarios:
                if temporario.exists():
                    temporario.unlink()

        total_hw += linhas_hw
        total_proc += linhas_proc
        if indice_dia % 5 == 0 or indice_dia == len(datas):
            print(
                f"{indice_dia}/{len(datas)} dias: "
                f"{total_hw:,} leituras HW; {total_proc:,} processos"
            )

    manifesto = {
        "TIPO": "SIMULACAO_FICTICIA_NAO_OPERACIONAL",
        "DATA_INICIO": inicio.isoformat(),
        "DATA_FIM_REFERENCIA": referencia.isoformat(timespec="seconds"),
        "SEMENTE": args.semente,
        "TOTAL_PCS": len(pcs),
        "TOTAL_DIAS": len(datas),
        "TOTAL_HARDWARE": total_hw,
        "TOTAL_PROCESSOS": total_proc,
        "PROCESSOS_POR_RODADA": args.processos,
        "INTERVALO_FICTICIO_SEGUNDOS": INTERVALO_SEGUNDOS_PADRAO,
        "BLOCOS_HORARIOS": list(BLOCOS_HORARIOS),
        "RODADAS_POR_BLOCO": RODADAS_POR_BLOCO,
        "PARES_DE_CSV": len(nomes),
        "CAMPOS_HARDWARE": CABECALHO_HARDWARE,
        "CAMPOS_PROCESSOS": CABECALHO_PROCESSOS,
        "PCS": [
            {
                "ID_PC": pc["id_pc"],
                "HOSTNAME": pc["hostname"],
                "ID_TORRE": pc["id_torre"],
                "TORRE": pc["nome_torre"],
                "MINERADORA": pc["mineradora"],
                "MONITORAMENTO_ATIVO": pc["monitoramento_ativo"],
                "CENARIO": perfis[pc["hostname"].upper()]["cenario"],
                "COMPONENTE_PRINCIPAL": perfis[pc["hostname"].upper()]["principal"],
                "LIMITES": {
                    componente: {
                        "ATENCAO": atencao,
                        "CRITICO": critico,
                    }
                    for componente, (atencao, critico) in pc["limites"].items()
                },
            }
            for pc in pcs
        ],
    }

    manifesto_path = destino.parent / "MANIFESTO_SIMULACAO.json"
    with manifesto_path.open("w", encoding="utf-8") as arquivo:
        json.dump(manifesto, arquivo, ensure_ascii=False, indent=2)
        arquivo.write("\n")

    print("=" * 65)
    print("MONITORE - SIMULACAO UNIFICADA")
    print("=" * 65)
    print(f"Referencia: {referencia:%d/%m/%Y %H:%M:%S}")
    print(f"Destino: {destino}")
    print(f"PCs cadastrados: {len(pcs)}")
    print(f"Concluido: {total_hw:,} leituras de hardware e {total_proc:,} processos")
    print(f"Manifesto: {manifesto_path}")
    print("ATENCAO: dados simulados, nao reais.")

    return manifesto_path, total_hw, total_proc


def criar_argumentos():
    parser = argparse.ArgumentParser(
        description="Captura unificada do MonitOre (real ou simulada)."
    )
    parser.add_argument(
        "--modo",
        choices=("real", "simular"),
        default="real",
        help="real (padrao) ou simular",
    )

    parser.add_argument(
        "--hostname",
        default=None,
        help="hostname cadastrado em PC_Industrial; no modo real, padrao = hostname da maquina",
    )
    parser.add_argument(
        "--rodadas",
        type=int,
        default=TOTAL_REGISTROS_PADRAO,
        help=f"numero de rodadas no modo real (padrao {TOTAL_REGISTROS_PADRAO})",
    )
    parser.add_argument(
        "--intervalo",
        type=int,
        default=INTERVALO_SEGUNDOS_PADRAO,
        help=f"intervalo entre rodadas no modo real, em segundos (padrao {INTERVALO_SEGUNDOS_PADRAO})",
    )
    parser.add_argument(
        "--minutos-por-lote",
        type=int,
        default=0,
        help="fecha o par de CSVs e inicia outro ao atingir este tempo (modo real)",
    )
    parser.add_argument(
        "--saida",
        default=".",
        help="diretorio local dos CSVs reais (padrao atual)",
    )
    parser.add_argument(
        "--sem-s3",
        action="store_true",
        help="no modo real, nao envia o lote para bronze/ no S3",
    )
    parser.add_argument(
        "--bucket",
        default=None,
        help="sobrescreve S3_BUCKET no modo real",
    )

    parser.add_argument(
        "--destino",
        default="demo/bronze",
        help="destino da simulacao (modo simular)",
    )
    parser.add_argument(
        "--data-referencia",
        default=None,
        help="YYYY-MM-DD ou YYYY-MM-DDTHH:MM:SS para o modo simular",
    )
    parser.add_argument(
        "--processos",
        type=int,
        default=PROCESSOS_POR_RODADA_PADRAO,
        help=f"numero de processos sinteticos por leitura no modo simular (padrao {PROCESSOS_POR_RODADA_PADRAO})",
    )
    parser.add_argument(
        "--sobrescrever",
        action="store_true",
        help="permite refazer arquivos simulados existentes",
    )
    parser.add_argument(
        "--semente",
        type=int,
        default=SEMENTE_PADRAO,
        help=f"semente do gerador no modo simular (padrao {SEMENTE_PADRAO})",
    )
    return parser


def main():
    carregar_env()
    parser = criar_argumentos()
    args = parser.parse_args()

    if args.modo == "real":
        if args.rodadas < 1:
            raise ValueError("--rodadas precisa ser >= 1.")
        if args.intervalo < 0:
            raise ValueError("--intervalo nao pode ser negativo.")
        executar_captura_real(args)
        return

    gerar_simulacao(args)


if __name__ == "__main__":
    main()
