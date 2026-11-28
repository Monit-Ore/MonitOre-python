"""Cenários, cobertura e consistência dos CSVs sem conexão com serviços."""
import csv
from datetime import datetime
import importlib.util
from pathlib import Path
import random
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import captura_simulada_torres as captura

CAMINHO = Path(__file__).resolve().parents[1] / "lambda" / "limpeza_unificada.py"
SPEC = importlib.util.spec_from_file_location("limpeza_simulacao", CAMINHO)
limpeza = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(limpeza)


class Banco:
    def __init__(self, registros):
        self.registros = registros

    def cursor(self, **kwargs):
        return self

    def execute(self, sql):
        self.sql = sql

    def fetchall(self):
        return self.registros

    def close(self):
        pass


def registros_banco(quantidade=30):
    registros = []
    for i in range(1, quantidade + 1):
        for nome in ("Processador", "Memória", "Armazenamento"):
            registros.append(dict(
                id_torre=i, nome_torre=f"Torre {i}", codigo=f"T{i}",
                monitoramento_ativo=i % 2, id_mineradora=(i - 1) // 10 + 1,
                mineradora=f"Mineradora {(i - 1) // 10 + 1}",
                id_pc_industrial=i, hostname=f"PC_{i}", componente=nome,
                atencao=70, critico=85,
            ))
    return registros


class TestSimulacao(unittest.TestCase):
    def test_consulta_preserva_torres_sem_pc_e_inativas(self):
        registros = registros_banco(2)
        registros.append(dict(registros[0], id_torre=99, id_pc_industrial=None,
                              hostname=None, componente=None, atencao=None, critico=None))
        banco = Banco(registros)
        torres = captura.consultar_torres(banco)
        self.assertEqual(len(torres), 3)
        self.assertEqual(set(torres[0]["limites"]), {"CPU", "RAM", "DISCO"})
        self.assertEqual(torres[1]["monitoramento_ativo"], 0)
        self.assertTrue(torres[-1]["pendencias"])
        self.assertIn("LEFT JOIN PC_Industrial", banco.sql)
        self.assertNotIn("WHERE", banco.sql)

    def test_limites_invalidos_e_hostname_duplicado(self):
        registros = registros_banco(1)
        registros[0]["critico"] = 60
        with self.assertRaises(ValueError):
            captura.consultar_torres(Banco(registros))
        registros = registros_banco(2)
        for r in registros:
            r["hostname"] = "PC_DUPLICADO"
        with self.assertRaises(ValueError):
            captura.consultar_torres(Banco(registros))

    def test_processos_respeitam_totais_nucleos_e_componentes(self):
        torre = captura.consultar_torres(Banco(registros_banco(1)))[0]
        captura.distribuir_cenarios([torre])
        pids = None
        for indice in (0, 8, 29):
            metricas = captura.valores_oscilantes(torre, indice, 1, random.Random(1))
            linhas = captura.gerar_processos(
                rodada=1, identificador_pc="PC_1", data="28/11/2026", hora="12:00:00",
                metricas=metricas, qtd_processos=8, processadores_virtuais=8, rng=random.Random(1),
            )
            for total, coluna in ((metricas["CPU_TOTAL_PCT"], 7), (metricas["RAM_TOTAL_PCT"], 8)):
                self.assertAlmostEqual(sum(l[coluna] for l in linhas), total, places=2)
            for linha in linhas:
                self.assertAlmostEqual(linha[6], linha[7] * 8, places=2)
                self.assertAlmostEqual(linha[9], round(linha[8] * metricas["RAM_TOTAL_MB"] / 100, 2))
            atuais = [l[4] for l in linhas]
            self.assertEqual(atuais, pids or atuais)
            pids = atuais
            if indice == 29:
                self.assertGreaterEqual(max(l[7] for l in linhas), 70)
        torre["limites"] = {"RAM": (70, 85)}
        metricas = captura.valores_oscilantes(torre, 29, 1, random.Random(1))
        linhas = captura.gerar_processos(
            rodada=1, identificador_pc="PC_1", data="28/11/2026", hora="12:00:00",
            metricas=metricas, qtd_processos=8, processadores_virtuais=8, rng=random.Random(1),
        )
        self.assertEqual(metricas["CPU_TOTAL_PCT"], "")
        self.assertTrue(all(l[6] == l[7] == "" for l in linhas))
        torre["limites"] = {"DISCO": (70, 85)}
        metricas = captura.valores_oscilantes(torre, 29, 1, random.Random(1))
        self.assertEqual(captura.gerar_processos(
            rodada=1, identificador_pc="PC_1", data="28/11/2026", hora="12:00:00",
            metricas=metricas, qtd_processos=8, processadores_virtuais=8, rng=random.Random(1)), [])

    def test_mes_tem_progressao_recuperacao_e_pressao_distinta(self):
        torres = captura.consultar_torres(Banco(registros_banco()))
        captura.distribuir_cenarios(torres)
        contagens = [0, 0, 0]
        historicos = {}
        for torre in torres:
            historico = []
            for i in range(30):
                m = captura.valores_oscilantes(torre, i, 1, random.Random(i))
                niveis = [captura.classificar(v, torre["limites"][c]) for c, v in m["valores"].items()]
                contagens[torre["id_mineradora"] - 1] += sum(n != "Normal" for n in niveis)
                historico.append(niveis)
            historicos[torre["id_torre"]] = historico
        self.assertGreater(contagens[0], contagens[1])
        self.assertGreater(contagens[1], contagens[2])
        progressivo = [n[0] for n in historicos[1]]
        self.assertEqual(progressivo[0], "Normal")
        self.assertIn("Atenção", progressivo)
        self.assertEqual(progressivo[-1], "Crítico")
        recuperacao = [n[2] for n in historicos[3]]
        self.assertIn("Crítico", recuperacao)
        self.assertEqual(recuperacao[-1], "Normal")
        recorrente = [n[1] for n in historicos[2]]
        self.assertIn("Normal", recorrente[10:])

    def test_csv_compativel_com_limpeza_e_sem_capturas_futuras(self):
        torre = captura.consultar_torres(Banco(registros_banco(1)))[0]
        captura.distribuir_cenarios([torre])
        referencia = datetime(2026, 11, 28, 12, 1)
        with tempfile.TemporaryDirectory() as pasta:
            resumo = captura.gerar_para_torre(
                torre=torre, pasta_saida=Path(pasta), sem_processos=False,
                dias=2, capturas_por_dia=4, rodadas_por_captura=50, agora=referencia,
                processadores_virtuais=8,
            )
            self.assertGreater(resumo["capturas"], 0)
            horarios = []
            for caminho in Path(pasta).rglob("*.csv"):
                self.assertTrue(caminho.read_bytes().startswith(b"\xef\xbb\xbf"))
                tipo = "hardware" if "HARDWARE" in caminho.name else "processos"
                texto = caminho.read_text(encoding="utf-8-sig")
                _, contagens = limpeza.limpar_texto(texto, tipo)
                self.assertEqual(contagens["invalidas"], 0)
                self.assertEqual(contagens["duplicadas"], 0)
                for linha in csv.DictReader(texto.splitlines(), delimiter=";"):
                    horarios.append(datetime.strptime(f"{linha['DATA']} {linha['HORA']}", "%d/%m/%Y %H:%M:%S"))
            self.assertEqual(max(horarios), datetime(2026, 11, 28, 11, 59, 59))
            self.assertEqual(min(horarios), datetime(2026, 11, 26, 12))
            self.assertLessEqual(max(horarios), referencia)

    def test_cli_relata_cobertura_incompleta(self):
        registros = registros_banco(1)
        registros.append(dict(registros[0], id_torre=2, id_pc_industrial=None,
                              hostname=None, componente=None, atencao=None, critico=None))
        connector = SimpleNamespace(connect=lambda **kwargs: Banco(registros))
        pacote = SimpleNamespace(connector=connector)
        with tempfile.TemporaryDirectory() as pasta, patch.dict("sys.modules", {
                "mysql": pacote, "mysql.connector": connector}), patch.object(captura, "configuracao_banco", return_value={}):
            codigo = captura.main(["--pasta-saida", pasta, "--dias", "2",
                                   "--rodadas-por-captura", "3", "--data-referencia", "2026-11-28", "--sem-s3"])
            self.assertEqual(codigo, 2)
            arquivos = list(Path(pasta).rglob("*.csv"))
            self.assertTrue(arquivos)
            self.assertTrue(all("torre_1_" in p.name for p in arquivos))
            self.assertFalse(list(Path(pasta).rglob("*.json")))

    def test_cli_salva_lotes_de_50_por_torre_na_mesma_pasta(self):
        connector = SimpleNamespace(connect=lambda **kwargs: Banco(registros_banco(3)))
        pacote = SimpleNamespace(connector=connector)
        for sem_processos in (False, True):
            with self.subTest(sem_processos=sem_processos), tempfile.TemporaryDirectory() as pasta, patch.dict("sys.modules", {
                    "mysql": pacote, "mysql.connector": connector}), patch.object(captura, "configuracao_banco", return_value={}):
                args = ["--pasta-saida", pasta, "--dias", "2",
                        "--data-referencia", "2026-11-28", "--sem-s3"]
                if sem_processos:
                    args.append("--sem-processos")
                self.assertEqual(captura.main(args), 0)
                destino = next(Path(pasta).iterdir())
                self.assertFalse(any(p.is_dir() for p in destino.iterdir()))
                self.assertEqual(len(list(destino.glob("*.csv"))), 144 if sem_processos else 288)
                self.assertTrue(all(p.suffix == ".csv" for p in destino.iterdir()))
                for tipo in ("hardware", "processos"):
                    nomes = [p.name for p in destino.glob(f"*_CAPTURA_{tipo.upper()}.csv")]
                    pcs, datas, total = set(), set(), 0
                    for nome in nomes:
                        texto = (destino / nome).read_text(encoding="utf-8-sig")
                        linhas = list(csv.DictReader(texto.splitlines(), delimiter=";"))
                        self.assertEqual(len(linhas), 50 if tipo == "hardware" else 400)
                        self.assertEqual(len({r["PC_INDUSTRIAL"] for r in linhas}), 1)
                        self.assertEqual({int(r["RODADA"]) for r in linhas}, set(range(1, 51)))
                        if tipo == "hardware":
                            instantes = [datetime.strptime(f"{r['DATA']} {r['HORA']}", "%d/%m/%Y %H:%M:%S") for r in linhas]
                            self.assertEqual(instantes[0].minute, 0)
                            self.assertEqual(instantes[0].second, 0)
                            self.assertEqual((instantes[-1] - instantes[0]).total_seconds(), 3599)
                            self.assertEqual({(b - a).total_seconds() for a, b in zip(instantes, instantes[1:])}, {73, 74})
                        pcs.update(r["PC_INDUSTRIAL"] for r in linhas)
                        datas.update(r["DATA"] for r in linhas)
                        total += len(linhas)
                        self.assertEqual(texto.count("RODADA;PC_INDUSTRIAL;DATA;HORA"), 1)
                        _, contagens = limpeza.limpar_texto(texto, tipo)
                        self.assertEqual(contagens["invalidas"], 0)
                        self.assertEqual(contagens["duplicadas"], 0)
                    self.assertEqual(total, 7200 if tipo == "hardware" else (0 if sem_processos else 57600))
                    if nomes:
                        self.assertEqual(pcs, {"PC_1", "PC_2", "PC_3"})
                        self.assertEqual(datas, {"27/11/2026", "28/11/2026"})

    def test_envia_so_csvs_apos_geracao_sem_gerdau_desativada(self):
        registros = registros_banco(3)
        for registro in registros:
            if registro["id_torre"] == 2:
                registro["hostname"] = "PC-GERDAU-02"
                registro["monitoramento_ativo"] = 0
        connector = SimpleNamespace(connect=lambda **kwargs: Banco(registros))
        with tempfile.TemporaryDirectory() as pasta:
            chamadas = []

            def enviar(**kwargs):
                # Todos os 4 CSVs das duas torres já existem no primeiro envio.
                self.assertEqual(len(list(Path(pasta).rglob("*.csv"))), 4)
                self.assertFalse(list(Path(pasta).rglob("*.json")))
                self.assertEqual(kwargs["Bucket"], "bucket-teste")
                self.assertEqual(kwargs["IfNoneMatch"], "*")
                chave = kwargs["Key"]
                self.assertTrue(chave.startswith("bronze/PC_"))
                self.assertNotIn("GERDAU", chave)
                self.assertRegex(chave, r"_20261128-030000_(hardware|processos)\.csv$")
                self.assertTrue(kwargs["Body"].read().startswith(b"\xef\xbb\xbf"))
                chamadas.append(chave)

            with patch.dict("sys.modules", {"mysql": SimpleNamespace(connector=connector), "mysql.connector": connector}), patch.object(
                    captura, "configuracao_banco", return_value={}), patch.object(
                    captura, "criar_cliente_s3", return_value=SimpleNamespace(put_object=enviar)):
                codigo = captura.main(["--pasta-saida", pasta, "--dias", "1", "--capturas-por-dia", "1",
                                       "--data-referencia", "2026-11-28", "--bucket", "bucket-teste"])
            self.assertEqual(codigo, 0)
            self.assertEqual(len(chamadas), 4)
            self.assertTrue(chamadas[0].endswith("_processos.csv"))
            self.assertTrue(chamadas[1].endswith("_hardware.csv"))

    def test_falha_s3_retorna_erro_e_preserva_csvs(self):
        connector = SimpleNamespace(connect=lambda **kwargs: Banco(registros_banco(1)))
        def falhar(**kwargs):
            raise OSError("Falha de rede simulada")
        with tempfile.TemporaryDirectory() as pasta, patch.dict("sys.modules", {
                "mysql": SimpleNamespace(connector=connector), "mysql.connector": connector}), patch.object(
                captura, "configuracao_banco", return_value={}), patch.object(
                captura, "criar_cliente_s3", return_value=SimpleNamespace(put_object=falhar)):
            codigo = captura.main(["--pasta-saida", pasta, "--dias", "1", "--capturas-por-dia", "1",
                                   "--data-referencia", "2026-11-28", "--bucket", "bucket-teste"])
            self.assertEqual(codigo, 1)
            self.assertEqual(len(list(Path(pasta).rglob("*.csv"))), 2)
            self.assertFalse(list(Path(pasta).rglob("*.json")))


if __name__ == "__main__":
    unittest.main()
