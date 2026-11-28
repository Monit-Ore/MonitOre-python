import argparse
import csv
from datetime import datetime, date, time, timedelta
import json
import math
import os
from pathlib import Path
import random
import tempfile
import unicodedata

BASE = Path(__file__).resolve().parent
BLOCOS_HORARIOS = (0, 6, 12, 18)
RODADAS_POR_BLOCO = 50
INTERVALO_SEGUNDOS = 10  # horário fictício; NÃO chama sleep
DIAS_SIMULACAO = 30
PROCESSOS_POR_RODADA = 12  # registros fictícios por leitura (QTD_PROCESSOS)
SEMENTE_PADRAO = 20261125
COMPONENTES = ("CPU", "RAM", "DISCO")
CABECALHO_HARDWARE = [
    "RODADA", "PC_INDUSTRIAL", "DATA", "HORA",
    "CPU_TOTAL_PCT", "RAM_TOTAL_PCT", "RAM_TOTAL_MB",
    "DISCO_TOTAL_PCT", "QTD_PROCESSOS",
]

CABECALHO_PROCESSOS = [
    "RODADA", "PC_INDUSTRIAL", "DATA", "HORA",
    "PID", "PROCESSO", "PROC_CPU_ABSOLUTA_PCT", "PROC_CPU_GLOBAL_PCT",
    "PROC_RAM_PCT", "PROC_RAM_MB",
]

NOMES_PROCESSOS = (
    "supervisor_torre.exe", "controle_elevacao.exe", "telemetria.exe",
    "monitoramento.exe", "coletor_sensores.exe", "interface_operador.exe",
    "alarm_service.exe", "scada_gateway.exe", "data_logger.exe",
    "network_agent.exe", "watchdog.exe", "historico.exe",
    "relatorios.exe", "sincronizador.exe", "backup_agent.exe",
    "diagnostico.exe", "parametrizacao.exe", "servico_local.exe",
    "auditoria.exe", "processo_auxiliar.exe", "comunicacao.exe",
    "atualizacao.exe", "supervisao.exe", "controle_local.exe",
    "carga_planejada.exe", "cache_service.exe", "collector.exe",
    "status_monitor.exe", "rotina_manutencao.exe", "operador_sessao.exe",
)

# Cenários para 20 PCs: 6 + 3 + 2 + 3 + 2 + 2 + 1 + 1 = 20.
# Se houver outra quantidade, distribui cenarios em ciclo (sem editar o BD).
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


def normalizar_componente(nome):
    s = unicodedata.normalize("NFD", str(nome or ""))
    s = "".join(c for c in s if unicodedata.category(c) != "Mn").upper()
    for componente in COMPONENTES:
        if componente in s:
            return componente
    return None


def conectar_mysql():
    """Conecta ao MySQL com endereco e senha padrao configurados para a demo."""
    try:
        import mysql.connector
    except ImportError as erro:
        raise RuntimeError("Instale: pip install mysql-connector-python") from erro
    host = os.getenv("MYSQL_HOST", "").strip()
    usuario = os.getenv("MYSQL_USER", "root").strip()
    senha = os.getenv("MYSQL_PASSWORD", "")
    if not host or not usuario:
        raise ValueError("MYSQL_HOST e MYSQL_USER nao podem ser vazios.")
    return mysql.connector.connect(
        host=host,
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=usuario,
        password=senha,
        database=os.getenv("MYSQL_DATABASE", "monitore"),
        connection_timeout=10,
    )


def buscar_pcs_mysql():
    """Retorna todos os PCs cadastrados e os limites EXATOS do banco."""
    sql = """
        SELECT p.id_pc_industrial AS id_pc, p.hostname,
               t.id_torre, t.nome AS nome_torre,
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
    try:
        conexao = conectar_mysql()
        try:
            cursor = conexao.cursor(dictionary=True)
            try:
                cursor.execute(sql)
                registros = cursor.fetchall()
            finally:
                cursor.close()
        finally:
            conexao.close()
    except Exception as erro:
        raise ConnectionError(f"Nao foi possivel ler os PCs e limites no MySQL: {erro}") from erro
    if not registros:
        raise ValueError("Nao foram encontrados PCs industriais no banco.")
    pcs = {}
    for r in registros:
        hostname = str(r["hostname"] or "").strip()
        if not hostname:
            raise ValueError("Existe um PC sem hostname no MySQL.")
        chave = hostname.upper()
        if chave not in pcs:
            pcs[chave] = {
                "id_pc": int(r["id_pc"]),
                "hostname": hostname,
                "id_torre": int(r["id_torre"]),
                "nome_torre": r["nome_torre"],
                "mineradora": r["mineradora"],
                "monitoramento_ativo": bool(r["monitoramento_ativo"]),
                "limites": {},
            }
        comp = normalizar_componente(r["componente"])
        if comp is None:
            continue
        if r["limite_atencao"] is None or r["limite_critico"] is None:
            raise ValueError(f"Limites incompletos para {hostname}/{comp}.")
        atencao, critico = float(r["limite_atencao"]), float(r["limite_critico"])
        if not (0 <= atencao < critico <= 100):
            raise ValueError(f"Limites invalidos para {hostname}/{comp}: {atencao}/{critico}.")
        if comp in pcs[chave]["limites"]:
            raise ValueError(f"Componente duplicado: {hostname}/{comp}.")
        pcs[chave]["limites"][comp] = (atencao, critico)
    # A regra do tratamento exige 3 componentes configurados para classificar a torre.
    incompletos = [p["hostname"] for p in pcs.values() if set(p["limites"]) != set(COMPONENTES)]
    if incompletos:
        raise ValueError("PCs sem CPU/RAM/DISCO e respectivos limites: " + ", ".join(incompletos))
    return sorted(pcs.values(), key=lambda p: (p["id_torre"], p["id_pc"]))


def inicio_semana(d):
    return d - timedelta(days=d.weekday())


def limitar(v, min_v=0.0, max_v=100.0):
    return max(min_v, min(max_v, v))


def alvos_semanais(cenario, componente, principal, a, c, offset, dia):
    """Consumo-base semanal. offset=0 semana atual, -1 anterior, etc.

    Perfil da previsao ancora a ultima leitura em NORMAL; a regressao usa as
    quatro medias anteriores (offset -4 a -1) para obter a inclinacao.
    """
    # Componentes secundarios continuam normais e com oscilacoes diferentes.
    base_segura = a * {"CPU": 0.53, "RAM": 0.60, "DISCO": 0.48}[componente]
    flutuacao_lenta = min(1.7, a * 0.025) * math.sin(dia.toordinal() / 8.7 + len(componente))
    if componente != principal:
        return limitar(base_segura + flutuacao_lenta, 0, max(0, a - 2.0))

    if cenario == "NORMAL" or cenario == "HISTORICO_INSUFICIENTE":
        return limitar(base_segura + flutuacao_lenta, 0, max(0, a - 2.0))

    if cenario == "ATENCAO_ATUAL":
        if offset <= -6:
            alvo = a * 0.77 + flutuacao_lenta
        else:
            alvo = a + min((c - a) * 0.32, 3.5) + 0.35 * math.sin(offset * 1.3)
        return limitar(alvo, 0, max(0, c - 0.25))

    if cenario == "CRITICO_ATUAL":
        if offset <= -7:
            alvo = a * 0.8 + flutuacao_lenta
        else:
            alvo = c + min(max(1.6, (100 - c) * 0.36), 4.5)
        return limitar(alvo, 0, 100)

    if cenario == "PREVISAO_ATENCAO":
        falta = min(9.0, max(3.0, a * 0.09))  # ~7.2 quando A=80
        ultimo = max(0.5, a - falta)
        passo = falta * 7.0 / 10.0  # proxima atencao em ~10 dias
        alvo = ultimo + passo * min(offset, 0)
        return limitar(alvo, 0, max(0, a - 0.5))

    if cenario == "PREVISAO_CRITICO":
        falta_atencao = min(3.0, max(0.8, a * 0.025))
        ultimo = max(0.5, a - falta_atencao)
        # previsao de critico em ~11 dias, mantendo o consumo atual NORMAL.
        passo = max(0.1, (c - ultimo) * 7.0 / 10.5)
        return limitar(ultimo + passo * min(offset, 0), 0, max(0, a - 0.35))

    if cenario == "CRESCIMENTO_PREOCUPANTE":
        # Quatro semanas anteriores estaveis, salto na semana atual.
        historico = {-4: a - 20.0, -3: a - 19.0, -2: a - 18.5, -1: a - 18.0}
        if offset == 0:
            alvo = a - 4.0
        elif offset in historico:
            alvo = historico[offset]
        else:
            alvo = a - 21.0 + flutuacao_lenta
        return limitar(alvo, 0, max(0, a - 0.5))

    if cenario == "PRESSAO_RECORRENTE":
        # Janela: S-3 alto, S-2 alto, S-1 baixo, atual alto -> 3 de 4.
        historico = {-4: a - 18, -3: a - 7, -2: a - 6, -1: a - 27, 0: a - 6}
        alvo = historico.get(offset, a - 15 + flutuacao_lenta)
        return limitar(alvo, 0, max(0, a - 0.5))

    raise ValueError(f"Cenario desconhecido: {cenario}")


def medir(pc, perfil, instante, numero_rodada, rng, processos_por_rodada):
    """Métricas sintéticas de hardware compatíveis com a captura real."""
    offset = (inicio_semana(instante.date()) - perfil["semana_atual"]).days // 7
    valores = {}
    for comp in COMPONENTES:
        a, c = pc["limites"][comp]
        alvo = alvos_semanais(
            perfil["cenario"], comp, perfil["principal"], a, c, offset, instante.date()
        )
        horario = instante.hour + instante.minute / 60
        amplitude = min(1.25, a * 0.014)
        ciclo = amplitude * math.sin((horario / 24) * 2 * math.pi + 0.8 * COMPONENTES.index(comp))
        ruido = rng.gauss(0, min(0.65, a * 0.008))
        resultado = alvo + ciclo + ruido

        if perfil["cenario"] == "NORMAL" and comp == "CPU" and rng.random() < 0.001:
            resultado += a * 0.38  # pico isolado de CPU
        if comp == perfil["principal"]:
            if perfil["cenario"] in (
                "PREVISAO_ATENCAO", "PREVISAO_CRITICO", "CRESCIMENTO_PREOCUPANTE",
                "PRESSAO_RECORRENTE",
            ):
                resultado = min(resultado, a - 0.35)
            if perfil["cenario"] == "ATENCAO_ATUAL" and offset >= -6:
                resultado = limitar(resultado, a + min(0.15, (c - a) / 3),
                                    c - min(0.1, (c - a) / 3))
            if perfil["cenario"] == "CRITICO_ATUAL" and offset >= -7:
                resultado = max(resultado, c)
        else:
            resultado = min(resultado, max(0, a - 0.25))
        valores[comp] = round(limitar(resultado), 2)

    ram_total_mb = (8192.0, 16384.0, 32768.0)[pc["id_pc"] % 3]
    linha_hw = [
        numero_rodada, pc["hostname"], instante.strftime("%d/%m/%Y"),
        instante.strftime("%H:%M:%S"), valores["CPU"], valores["RAM"],
        ram_total_mb, valores["DISCO"], processos_por_rodada,
    ]
    return linha_hw, valores, ram_total_mb


def gerar_linhas_processos(pc, instante, rodada, valores, ram_total_mb,
                           processos_por_rodada, rng):
    """Gera todos os campos da captura de PROCESSOS, sem ler processos reais.

    PROC_CPU_GLOBAL_PCT é a participação do processo na CPU global.
    PROC_CPU_ABSOLUTA_PCT usa a quantidade simulada de CPUs lógicas.
    A soma dos processos simulados é uma fração do consumo global; a parte
    restante representa SO e processos não detalhados. QTD_PROCESSOS conta
    apenas os processos listados aqui, para manter consistência entre CSVs.
    """
    n = processos_por_rodada
    nucleos = (4, 8, 12)[pc["id_pc"] % 3]
    pesos_cpu = [rng.gammavariate(1.3, 1.0) for _ in range(n)]
    pesos_ram = [rng.gammavariate(1.5, 1.0) for _ in range(n)]
    soma_cpu = sum(pesos_cpu)
    soma_ram = sum(pesos_ram)
    cpu_detalhada = valores["CPU"] * 0.78
    ram_detalhada = valores["RAM"] * 0.80
    data = instante.strftime("%d/%m/%Y")
    hora = instante.strftime("%H:%M:%S")
    for i in range(n):
        global_cpu = cpu_detalhada * pesos_cpu[i] / soma_cpu
        cpu_absoluta = global_cpu * nucleos
        ram_pct = ram_detalhada * pesos_ram[i] / soma_ram
        ram_mb = ram_total_mb * ram_pct / 100
        # PID estável por processo/PC, sem colisões entre máquinas do teste.
        pid = 1000 + pc["id_pc"] * 1000 + i * 7
        yield [
            rodada, pc["hostname"], data, hora, pid, NOMES_PROCESSOS[i],
            round(cpu_absoluta, 2), round(global_cpu, 2),
            round(ram_pct, 2), round(ram_mb, 2),
        ]


def distribuir_cenarios(pcs, referencia):
    semana_atual = inicio_semana(referencia.date())
    perfis = {}
    for idx, pc in enumerate(pcs):
        # distribui entre diferentes componentes, para demonstrar CPU/RAM/Disco
        cenario = CENARIOS_PADRAO[idx % len(CENARIOS_PADRAO)]
        principal = COMPONENTES[idx % 3]
        perfis[pc["hostname"].upper()] = {
            "cenario": cenario,
            "principal": principal,
            "semana_atual": semana_atual,
        }
    return perfis


def gerar_simulacao(pcs, referencia, destino, sobrescrever=False,
                    semente=SEMENTE_PADRAO, processos_por_rodada=PROCESSOS_POR_RODADA):
    """Gera 30 pares de CSVs: hardware e processos, no formato da captura.

    O dia de referência é incluído, mas não são geradas leituras posteriores
    ao horário de referência. Cada bloco de 50 rodadas cobre 490 segundos.
    """
    if not 1 <= processos_por_rodada <= len(NOMES_PROCESSOS):
        raise ValueError(f"--processos deve estar entre 1 e {len(NOMES_PROCESSOS)}")
    if not pcs:
        raise ValueError("Nenhum PC Industrial foi retornado pelo MySQL.")
    if referencia.tzinfo is not None:
        raise ValueError("Use referência local sem timezone para gerar DATA/HORA.")

    destino = Path(destino).resolve()
    perfis = distribuir_cenarios(pcs, referencia)
    inicio = referencia.date() - timedelta(days=DIAS_SIMULACAO - 1)
    datas = [inicio + timedelta(days=i) for i in range(DIAS_SIMULACAO)]
    nomes = [
        (f"SIMULACAO_{dia.isoformat()}_CAPTURA_HARDWARE.csv",
         f"SIMULACAO_{dia.isoformat()}_CAPTURA_PROCESSOS.csv")
        for dia in datas
    ]
    existentes = [nome for par in nomes for nome in par if (destino / nome).exists()]
    if existentes and not sobrescrever:
        raise FileExistsError(
            f"Encontrados {len(existentes)} arquivos simulados em {destino}. "
            "Use --sobrescrever para refazer somente arquivos desta simulação."
        )

    destino.mkdir(parents=True, exist_ok=True)
    rng = random.Random(semente)
    total_hw = total_proc = 0
    for indice_dia, (dia, par_nomes) in enumerate(zip(datas, nomes), 1):
        temporarios = []
        linhas_hw = linhas_proc = 0
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", newline="", encoding="utf-8-sig", dir=destino,
                prefix="simulacao_hw_tmp_", suffix=".csv", delete=False,
            ) as arq_hw, tempfile.NamedTemporaryFile(
                mode="w", newline="", encoding="utf-8-sig", dir=destino,
                prefix="simulacao_proc_tmp_", suffix=".csv", delete=False,
            ) as arq_proc:
                temporarios = [Path(arq_hw.name), Path(arq_proc.name)]
                hw = csv.writer(arq_hw, delimiter=";")
                proc = csv.writer(arq_proc, delimiter=";")
                hw.writerow(CABECALHO_HARDWARE)
                proc.writerow(CABECALHO_PROCESSOS)

                for hora_bloco in BLOCOS_HORARIOS:
                    inicio_bloco = datetime.combine(dia, time(hour=hora_bloco))
                    final_bloco = inicio_bloco + timedelta(
                        seconds=(RODADAS_POR_BLOCO - 1) * INTERVALO_SEGUNDOS
                    )
                    if final_bloco > referencia:
                        continue
                    for pc in pcs:
                        perfil = perfis[pc["hostname"].upper()]
                        if perfil["cenario"] == "HISTORICO_INSUFICIENTE":
                            if inicio_semana(dia) < perfil["semana_atual"] - timedelta(weeks=1):
                                continue
                        for rodada in range(1, RODADAS_POR_BLOCO + 1):
                            instante = inicio_bloco + timedelta(
                                seconds=(rodada - 1) * INTERVALO_SEGUNDOS
                            )
                            linha_hw, valores, ram_total_mb = medir(
                                pc, perfil, instante, rodada, rng, processos_por_rodada,
                            )
                            hw.writerow(linha_hw)
                            linhas_hw += 1
                            for linha_proc in gerar_linhas_processos(
                                pc, instante, rodada, valores, ram_total_mb,
                                processos_por_rodada, rng,
                            ):
                                proc.writerow(linha_proc)
                                linhas_proc += 1
            # Escrever os dois arquivos completos antes de atualizar os finais.
            for temporario, nome in zip(temporarios, par_nomes):
                os.replace(temporario, destino / nome)
        finally:
            for temporario in temporarios:
                if temporario.exists():
                    temporario.unlink()
        total_hw += linhas_hw
        total_proc += linhas_proc
        if indice_dia % 5 == 0 or indice_dia == len(datas):
            print(f"{indice_dia}/{len(datas)} dias: {total_hw:,} leituras HW; "
                  f"{total_proc:,} registros de processos")

    manifesto = {
        "TIPO": "SIMULACAO_FICTICIA_NAO_OPERACIONAL",
        "DATA_INICIO": inicio.isoformat(),
        "DATA_FIM_REFERENCIA": referencia.isoformat(timespec="seconds"),
        "SEMENTE": semente,
        "TOTAL_PCS": len(pcs),
        "TOTAL_DIAS": len(datas),
        "TOTAL_HARDWARE": total_hw,
        "TOTAL_PROCESSOS": total_proc,
        "PROCESSOS_POR_RODADA": processos_por_rodada,
        "INTERVALO_FICTICIO_SEGUNDOS": INTERVALO_SEGUNDOS,
        "BLOCOS_HORARIOS": list(BLOCOS_HORARIOS),
        "RODADAS_POR_BLOCO": RODADAS_POR_BLOCO,
        "PARES_DE_CSV": len(nomes),
        "CAMPOS_HARDWARE": CABECALHO_HARDWARE,
        "CAMPOS_PROCESSOS": CABECALHO_PROCESSOS,
        "PCS": [
            {
                "ID_PC": p["id_pc"], "HOSTNAME": p["hostname"],
                "ID_TORRE": p["id_torre"], "TORRE": p["nome_torre"],
                "MINERADORA": p["mineradora"],
                "MONITORAMENTO_ATIVO": p["monitoramento_ativo"],
                "CENARIO": perfis[p["hostname"].upper()]["cenario"],
                "COMPONENTE_PRINCIPAL": perfis[p["hostname"].upper()]["principal"],
                "LIMITES": {
                    comp: {"ATENCAO": a, "CRITICO": c}
                    for comp, (a, c) in p["limites"].items()
                },
            } for p in pcs
        ],
    }
    manifesto_path = destino.parent / "MANIFESTO_SIMULACAO.json"
    temporario_manifesto = manifesto_path.with_suffix(".json.tmp")
    try:
        with temporario_manifesto.open("w", encoding="utf-8") as arquivo:
            json.dump(manifesto, arquivo, ensure_ascii=False, indent=2)
            arquivo.write("\n")
        os.replace(temporario_manifesto, manifesto_path)
    finally:
        if temporario_manifesto.exists():
            temporario_manifesto.unlink()
    return manifesto_path, total_hw, total_proc


def main():
    parser = argparse.ArgumentParser(
        description="Monit Ore: 30 dias de CAPTURA FICTÍCIA de hardware e processos"
    )
    parser.add_argument(
        "--destino", default="demo/bronze",
        help="Destino dos CSVs (padrão: demo/bronze; nunca misturar com a Bronze real).",
    )
    parser.add_argument(
        "--data-referencia", default=None,
        help="YYYY-MM-DD ou YYYY-MM-DDTHH:MM:SS (padrão: agora local)",
    )
    parser.add_argument(
        "--processos", type=int, default=PROCESSOS_POR_RODADA,
        help="Número de processos sintéticos por leitura (padrão 12; máximo 30).",
    )
    parser.add_argument(
        "--sobrescrever", action="store_true",
        help="Substituir arquivos SIMULACAO_* já existentes, sem mexer nos reais.",
    )
    parser.add_argument("--semente", type=int, default=SEMENTE_PADRAO)
    args = parser.parse_args()
    try:
        if args.data_referencia:
            referencia = datetime.fromisoformat(args.data_referencia)
            if len(args.data_referencia) == 10:
                referencia = referencia.replace(hour=23, minute=59, second=59)
        else:
            referencia = datetime.now()
        print("=" * 65)
        print("MONIT ORE - SIMULACAO FICTICIA DE CAPTURA (30 DIAS)")
        print("=" * 65)
        print(f"Referencia: {referencia:%d/%m/%Y %H:%M:%S}")
        print(f"Destino: {Path(args.destino).resolve()}")
        print("Banco: SOMENTE leitura; nenhum INSERT, UPDATE ou DELETE")
        pcs = buscar_pcs_mysql()
        print(f"PCs cadastrados: {len(pcs)}")
        manifesto, qtd_hw, qtd_proc = gerar_simulacao(
            pcs, referencia, args.destino,
            sobrescrever=args.sobrescrever, semente=args.semente,
            processos_por_rodada=args.processos,
        )
        print(f"Concluído: {qtd_hw:,} leituras de hardware e {qtd_proc:,} processos")
        print(f"Cenários documentados em: {manifesto}")
        print("ATENÇÃO: dados simulados, não reais. Use apenas para demonstração.")
    except (OSError, ValueError, RuntimeError, ConnectionError) as erro:
        print(f"ERRO NA SIMULAÇÃO: {erro}")
        raise SystemExit(1) from erro


if __name__ == "__main__":
    main()
