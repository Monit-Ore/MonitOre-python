"""Verificacao local: sem MySQL, AWS ou coleta de dados reais."""

import csv
import io
import json
from pathlib import Path
import tempfile
import unittest

import captura_padronizada as captura


class ErroS3(Exception):
    def __init__(self):
        self.response = {"Error": {"Code": "PreconditionFailed"}}


class S3Memoria:
    def __init__(self):
        self.objetos = {}
        self.tentativas = []
        self.falhar_hardware = False

    def put_object(self, **args):
        chave = args["Key"]
        self.tentativas.append(chave)
        if self.falhar_hardware and chave.endswith("_hardware.csv"):
            raise OSError("Falha de rede de teste")
        if chave in self.objetos:
            raise ErroS3()
        self.objetos[chave] = args["Body"]

    def get_object(self, **args):
        return {"Body": io.BytesIO(self.objetos[args["Key"]])}


class TestCaptura(unittest.TestCase):
    def criar_lote(self, destino, layout="particionado", componentes=None):
        lote = captura.LoteCaptura(destino, "PC_TESTE", layout)
        lote.adicionar([1, "PC_TESTE", "27/11/2026", "12:00:00", 5, 30, 8192, 40, 1],
                       [[1, "PC_TESTE", "27/11/2026", "12:00:00", 123,
                         "processo;com acento á", 8, 2, 3, 245.76]])
        return lote.fechar("interrupcao")

    def test_aliases_e_acentos(self):
        self.assertEqual(captura.identificar_componentes(
            ["Processador", "Memória", "Armazenamento"]), {"CPU", "RAM", "DISCO"})

    def test_csv_e_manifesto_de_lote_parcial(self):
        with tempfile.TemporaryDirectory() as destino:
            caminho = self.criar_lote(destino)
            marker = json.loads(caminho.read_bytes())
            self.assertEqual(marker["motivo"], "interrupcao")
            self.assertEqual(marker["registros_hardware"], 1)
            self.assertEqual(marker["registros_processos"], 1)
            arquivo = caminho.parent / marker["arquivos"][0]["nome"]
            self.assertTrue(arquivo.read_bytes().startswith(b"\xef\xbb\xbf"))
            with arquivo.open(encoding="utf-8-sig", newline="") as csvfile:
                linhas = list(csv.DictReader(csvfile, delimiter=";"))
            self.assertEqual(linhas[0]["PROCESSO"], "processo;com acento á")
            self.assertEqual(set(linhas[0]), set(captura.CABECALHO_PROCESSOS))

    def test_falha_nao_publica_marker_e_permite_reenvio(self):
        with tempfile.TemporaryDirectory() as destino:
            caminho = self.criar_lote(destino)
            cliente = S3Memoria()
            cliente.falhar_hardware = True
            self.assertFalse(captura.enviar_lote(caminho, "bucket-teste", cliente))
            self.assertEqual(len(cliente.objetos), 1)
            self.assertFalse(caminho.with_suffix(".enviado.json").exists())
            cliente.falhar_hardware = False
            self.assertTrue(captura.enviar_lote(caminho, "bucket-teste", cliente))
            self.assertEqual(len(cliente.objetos), 3)
            self.assertTrue(cliente.tentativas[-1].endswith("_lote.json"))
            self.assertTrue(caminho.with_suffix(".enviado.json").exists())
            tentativas = len(cliente.tentativas)
            self.assertTrue(captura.enviar_lote(caminho, "bucket-teste", cliente))
            self.assertEqual(len(cliente.tentativas), tentativas)

    def test_colisao_preserva_objeto_e_nao_publica_marker(self):
        with tempfile.TemporaryDirectory() as destino:
            caminho = self.criar_lote(destino)
            marker = json.loads(caminho.read_bytes())
            chave = marker["arquivos"][0]["chave"]
            cliente = S3Memoria()
            cliente.objetos[chave] = b"outro conteudo"
            self.assertFalse(captura.enviar_lote(caminho, "bucket-teste", cliente))
            self.assertEqual(cliente.objetos[chave], b"outro conteudo")
            self.assertNotIn(marker["chave_marker"], cliente.objetos)

    def test_csv_modificado_nao_e_enviado(self):
        with tempfile.TemporaryDirectory() as destino:
            caminho = self.criar_lote(destino)
            marker = json.loads(caminho.read_bytes())
            arquivo = caminho.parent / marker["arquivos"][0]["nome"]
            arquivo.write_bytes(b"alterado")
            cliente = S3Memoria()
            self.assertFalse(captura.enviar_lote(caminho, "bucket-teste", cliente))
            self.assertEqual(cliente.objetos, {})

    def test_layout_plano_e_diretorios_exclusivos(self):
        with tempfile.TemporaryDirectory() as destino:
            primeiro = self.criar_lote(destino, "plano")
            segundo = self.criar_lote(destino, "plano")
            self.assertNotEqual(primeiro.parent, segundo.parent)
            marker = json.loads(primeiro.read_bytes())
            for arquivo in marker["arquivos"]:
                self.assertEqual(arquivo["chave"], "bronze/" + arquivo["nome"])

    def test_parametros_invalidos(self):
        for argv in (["--rodadas", "0"], ["--intervalo", "-1"],
                     ["--intervalo", "nan"], ["--minutos-por-lote", "inf"]):
            with self.subTest(argv=argv), self.assertRaises(SystemExit) as erro:
                captura.main(argv)
            self.assertEqual(erro.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
