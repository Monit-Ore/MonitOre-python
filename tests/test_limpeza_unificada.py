import csv
import importlib.util
import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import quote_plus

CAMINHO = Path(__file__).resolve().parents[1] / "lambda" / "limpeza_unificada.py"
SPEC = importlib.util.spec_from_file_location("limpeza_unificada", CAMINHO)
limpeza = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(limpeza)


def csv_texto(tipo, linhas):
    saida = io.StringIO(newline="")
    writer = csv.writer(saida, delimiter=";")
    writer.writerow(limpeza.COLUNAS[tipo])
    writer.writerows(linhas)
    return saida.getvalue()


def hardware(**mudancas):
    valores = ["1", "PC_TESTE", "28/11/2026", "12:00:00", "20,5", "30", "8192", "40", "2"]
    registro = dict(zip(limpeza.COLUNAS["hardware"], valores))
    registro.update(mudancas)
    return [registro[campo] for campo in limpeza.COLUNAS["hardware"]]


class S3Memoria:
    def __init__(self, dados):
        self.dados = dados
        self.gravados = {}
        self.leituras = []

    def get_object(self, **args):
        self.leituras.append(args)
        return {"Body": io.BytesIO(self.dados[args["Key"]])}

    def put_object(self, **args):
        self.gravados[args["Key"]] = args["Body"]


class S3Lote(S3Memoria):
    def __init__(self, dados):
        super().__init__(dados)
        self.listagens = []

    def get_paginator(self, nome):
        if nome != "list_objects_v2":
            raise AssertionError(nome)
        return self

    def paginate(self, **args):
        self.listagens.append(args)
        chaves = sorted(chave for chave in self.dados if chave.startswith(args["Prefix"]))
        if not chaves:
            yield {}
        for indice in range(0, len(chaves), 2):
            yield {"Contents": [{"Key": chave} for chave in chaves[indice:indice + 2]]}


def evento(chave):
    return {"Records": [{
        "eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
        "s3": {"bucket": {"name": "teste"}, "object": {"key": quote_plus(chave)}},
    }]}


class TestLimpeza(unittest.TestCase):
    def test_lote_s3_paginacao_limpeza_e_retomada(self):
        hw = csv_texto("hardware", [hardware(), hardware(), hardware(CPU_TOTAL_PCT="101")]).encode("utf-8-sig")
        proc = csv_texto("processos", [["1", "PC", "28/11/2026", "12:00:00", "123", "app", "120", "30", "10", "819"]]).encode("utf-8-sig")
        dados = {
            "bronze/PC teste/01_hardware.csv": hw,
            "bronze/PC teste/02_processos.csv": proc,
            "bronze/PC teste/03_CAPTURA_HARDWARE.csv": hw,
            "bronze/PC teste/04_hardware.csv": b"cabecalho invalido",
            "bronze/PC teste/manifesto.json": b"{}",
            "bronze/PC teste/": b"",
            "bronze/OUTRO/01_hardware.csv": hw,
            "prata/PC teste/03_CAPTURA_HARDWARE.csv": b"ja limpo",
        }
        cliente = S3Lote(dados)
        with self.assertLogs(limpeza.LOGGER, level="INFO"):
            resumo = limpeza.processar_bucket("teste", cliente, "bronze/PC teste/")
        self.assertEqual(resumo["encontrados"], 4)
        self.assertEqual(resumo["processados"], 2)
        self.assertEqual(resumo["ja_existentes"], 1)
        self.assertEqual(resumo["ignorados"], 2)
        self.assertEqual(resumo["validas"], 2)
        self.assertEqual(resumo["invalidas"], 1)
        self.assertEqual(resumo["duplicadas"], 1)
        self.assertEqual(resumo["falhas"][0]["origem"], "bronze/PC teste/04_hardware.csv")
        self.assertEqual(set(cliente.gravados), {"prata/PC teste/01_hardware.csv", "prata/PC teste/02_processos.csv"})
        self.assertTrue(all(c.startswith(b"\xef\xbb\xbf") for c in cliente.gravados.values()))
        self.assertEqual(cliente.dados, dados)
        self.assertEqual([c["Prefix"] for c in cliente.listagens], ["prata/PC teste/", "bronze/PC teste/"])
        self.assertEqual(len(cliente.leituras), 3)

    def test_lote_reprocessar_e_prefixo_vazio(self):
        chave = "bronze/PC_hardware.csv"
        destino = "prata/PC_hardware.csv"
        cliente = S3Lote({chave: csv_texto("hardware", [hardware()]).encode(), destino: b"anterior"})
        resumo = limpeza.processar_bucket("teste", cliente)
        self.assertEqual(resumo["ja_existentes"], 1)
        self.assertEqual(cliente.leituras, [])
        resumo = limpeza.processar_bucket("teste", cliente, reprocessar=True)
        self.assertEqual(resumo["processados"], 1)
        self.assertIn(destino, cliente.gravados)
        self.assertEqual(cliente.listagens[-1]["Prefix"], "bronze/")
        vazio = limpeza.processar_bucket("teste", S3Lote({}))
        self.assertEqual(vazio["encontrados"], 0)
        self.assertEqual(vazio["falhas"], [])
        with self.assertRaises(ValueError):
            limpeza.processar_bucket("teste", cliente, "prata/")

    def test_cli_s3_credenciais_e_codigo_de_falha(self):
        cliente = S3Lote({"bronze/PC_hardware.csv": b"invalido"})
        sessao = SimpleNamespace(client=lambda servico: cliente)
        with patch.dict("sys.modules", {"boto3": SimpleNamespace(Session=lambda **kwargs: sessao)}), patch("builtins.print"), self.assertLogs(limpeza.LOGGER, level="ERROR"):
            self.assertEqual(limpeza.main(["--bucket", "teste"]), 1)
        with patch("sys.stderr", new_callable=io.StringIO):
            for argumentos in (["--bucket", "teste", "--entrada", "capturas"],
                               ["--bucket", "teste", "--prefixo", "prata/"], []):
                with self.subTest(argumentos=argumentos), self.assertRaises(SystemExit) as erro:
                    limpeza.main(argumentos)
                self.assertEqual(erro.exception.code, 2)

    def test_validacao_duplicatas_e_ordenacao(self):
        linhas = [hardware(RODADA="2", HORA="13:00:00"), hardware(), hardware(),
                  hardware(CPU_TOTAL_PCT="101"), hardware(RAM_TOTAL_PCT="NaN"),
                  hardware(DATA="31/02/2026"), hardware(QTD_PROCESSOS="1.5"),
                  hardware(RODADA="3", CPU_TOTAL_PCT="", RAM_TOTAL_MB="N/A")]
        texto, total = limpeza.limpar_texto(csv_texto("hardware", linhas), "hardware")
        registros = list(csv.DictReader(io.StringIO(texto), delimiter=";"))
        self.assertEqual(total, {"entradas": 8, "validas": 3, "invalidas": 4, "duplicadas": 1})
        self.assertEqual([r["RODADA"] for r in registros], ["1", "3", "2"])
        self.assertEqual(registros[0]["CPU_TOTAL_PCT"], "20.5")
        self.assertEqual(registros[1]["RAM_TOTAL_MB"], "")

    def test_processos_cpu_multicore_e_nome_com_delimitador(self):
        base = ["1", "PC", "28/11/2026", "12:00:00", "123", "aplicação;teste", "240", "60", "", ""]
        texto, total = limpeza.limpar_texto(csv_texto("processos", [base, base, base[:4] + ["1.5"] + base[5:]]), "processos")
        self.assertEqual(total["validas"], 1)
        self.assertEqual(total["duplicadas"], 1)
        self.assertEqual(total["invalidas"], 1)
        self.assertIn("aplicação;teste", texto)

    def test_esquema_invalido_falha(self):
        for texto in ("", "RODADA;DATA\n1;28/11/2026", ";".join(limpeza.COLUNAS["hardware"] + ("DATA",))):
            with self.subTest(texto=texto), self.assertRaises(ValueError):
                limpeza.limpar_texto(texto, "hardware")

    def test_linha_com_coluna_extra_rejeitada(self):
        _, total = limpeza.limpar_texto(csv_texto("hardware", [hardware() + ["extra"], hardware()]), "hardware")
        self.assertEqual(total["invalidas"], 1)
        self.assertEqual(total["validas"], 1)

    def test_evento_s3_chave_codificada_bom_e_repeticao(self):
        chave = "bronze/PC teste/2026/11/28/PC teste_20261128-120000_hardware.csv"
        cliente = S3Memoria({chave: csv_texto("hardware", [hardware()]).encode("utf-8-sig")})
        entrada = evento(chave)
        entrada["Records"][0]["s3"]["object"]["versionId"] = "v1"
        resposta = limpeza.lambda_handler(entrada, None, cliente)
        destino = chave.replace("bronze/", "prata/", 1)
        self.assertEqual(resposta["processados"][0]["chave"], destino)
        self.assertTrue(cliente.gravados[destino].startswith(b"\xef\xbb\xbf"))
        self.assertEqual(cliente.leituras[0]["VersionId"], "v1")
        antes = dict(cliente.gravados)
        limpeza.lambda_handler(entrada, None, cliente)
        self.assertEqual(cliente.gravados, antes)

    def test_eventos_ignorados_sem_cliente(self):
        for chave in ("prata/PC_hardware.csv", "silver/PC_hardware.csv", "bronze/lote.json", "bronze/outro.csv"):
            self.assertEqual(limpeza.lambda_handler(evento(chave), None)["ignorados"], 1)
        self.assertEqual(limpeza.lambda_handler({"Event": "s3:TestEvent"}, None)["processados"], [])

    def test_erro_s3_propaga(self):
        with self.assertRaises(KeyError):
            limpeza.lambda_handler(evento("bronze/pc_hardware.csv"), None, S3Memoria({}))

    def test_captura_somente_disco_preserva_quantidade_ausente(self):
        linha = hardware(CPU_TOTAL_PCT="", RAM_TOTAL_PCT="", RAM_TOTAL_MB="", QTD_PROCESSOS="")
        texto, contagens = limpeza.limpar_texto(csv_texto("hardware", [linha]), "hardware")
        self.assertEqual(contagens["validas"], 1)
        registro = next(csv.DictReader(io.StringIO(texto), delimiter=";"))
        self.assertEqual(registro["QTD_PROCESSOS"], "")
        self.assertEqual(registro["DISCO_TOTAL_PCT"], "40.0")
        self.assertEqual(registro["CPU_TOTAL_PCT"], "")

    def test_coluna_adicional_preservada(self):
        texto = csv_texto("hardware", [hardware()])
        linhas = list(csv.reader(io.StringIO(texto), delimiter=";"))
        linhas[0].append("ORIGEM_SENSOR")
        linhas[1].append("sensor;á")
        saida = io.StringIO()
        csv.writer(saida, delimiter=";").writerows(linhas)
        limpo, _ = limpeza.limpar_texto(saida.getvalue(), "hardware")
        self.assertEqual(next(csv.DictReader(io.StringIO(limpo), delimiter=";"))["ORIGEM_SENSOR"], "sensor;á")

    def test_sem_processos_preserva_cabecalho(self):
        texto, contagens = limpeza.limpar_texto(csv_texto("processos", []), "processos")
        self.assertEqual(contagens["validas"], 0)
        self.assertEqual(csv.DictReader(io.StringIO(texto), delimiter=";").fieldnames,
                         list(limpeza.COLUNAS["processos"]))

    def test_local_preserva_originais_e_subpastas(self):
        with tempfile.TemporaryDirectory() as pasta:
            entrada = Path(pasta) / "bronze"
            origem = entrada / "PC" / "PC_20261128-120000_hardware.csv"
            origem.parent.mkdir(parents=True)
            original = csv_texto("hardware", [hardware()]).encode("utf-8-sig")
            origem.write_bytes(original)
            saida = entrada / "silver"
            for _ in range(2):
                resultados = limpeza.processar_pasta(entrada, saida)
                self.assertEqual(len(resultados), 1)
                self.assertEqual(resultados[0]["validas"], 1)
            self.assertEqual(origem.read_bytes(), original)
            self.assertTrue((saida / origem.relative_to(entrada)).exists())
            with self.assertRaises(ValueError):
                limpeza.processar_pasta(entrada, entrada)
            with self.assertRaises(ValueError):
                limpeza.processar_arquivo(origem, origem)

    def test_arquivo_invalido_nao_substitui_silver(self):
        with tempfile.TemporaryDirectory() as pasta:
            origem = Path(pasta) / "teste_CAPTURA_HARDWARE.csv"
            destino = Path(pasta) / "teste_LIMPEZA_HARDWARE.csv"
            origem.write_text("invalido", encoding="utf-8")
            destino.write_bytes(b"silver anterior")
            with self.assertRaises(ValueError):
                limpeza.processar_arquivo(origem, destino)
            self.assertEqual(destino.read_bytes(), b"silver anterior")


if __name__ == "__main__":
    unittest.main()
