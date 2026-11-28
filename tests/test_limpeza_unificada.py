import csv
import importlib.util
import io
from pathlib import Path
import unittest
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


def evento(chave):
    return {"Records": [{
        "eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
        "s3": {"bucket": {"name": "teste"}, "object": {"key": quote_plus(chave)}},
    }]}


class TestLimpeza(unittest.TestCase):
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
        destino = chave.replace("bronze/", "silver/", 1)
        self.assertEqual(resposta["processados"][0]["chave"], destino)
        self.assertTrue(cliente.gravados[destino].startswith(b"\xef\xbb\xbf"))
        self.assertEqual(cliente.leituras[0]["VersionId"], "v1")
        antes = dict(cliente.gravados)
        limpeza.lambda_handler(entrada, None, cliente)
        self.assertEqual(cliente.gravados, antes)

    def test_eventos_ignorados_sem_cliente(self):
        for chave in ("silver/PC_hardware.csv", "bronze/lote.json", "bronze/outro.csv"):
            self.assertEqual(limpeza.lambda_handler(evento(chave), None)["ignorados"], 1)
        self.assertEqual(limpeza.lambda_handler({"Event": "s3:TestEvent"}, None)["processados"], [])

    def test_erro_s3_propaga(self):
        with self.assertRaises(KeyError):
            limpeza.lambda_handler(evento("bronze/pc_hardware.csv"), None, S3Memoria({}))


if __name__ == "__main__":
    unittest.main()
