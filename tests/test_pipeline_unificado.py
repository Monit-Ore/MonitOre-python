"""Captura real (somente escrita) -> limpeza -> todos os JSONs do tratamento."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import quote_plus

from botocore.exceptions import ClientError
from test_limpeza_unificada import limpeza
import test_tratamento_unificado as contratos

captura = contratos.carregar("captura_integracao", "etl unificada/captura_unificada.py")
tratamento = contratos.unificado


class S3Pipeline(contratos.S3Memoria):
    def head_object(self, **args):
        if args["Key"] not in self.objetos:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {}


class TestPipeline(unittest.TestCase):
    def criar_captura(self, pasta, cliente=None):
        pcs, limites, hardware, processos = contratos.fixtures()
        lote = captura.LoteReal("PC1", pasta, enviar_s3=cliente is not None,
                                bucket="teste", cliente_s3=cliente)
        for hw, proc in zip(hardware, processos, strict=True):
            if hw["PC_INDUSTRIAL"] == "PC1":
                lote.adicionar([hw[c] for c in captura.CABECALHO_HARDWARE],
                               [[proc[c] for c in captura.CABECALHO_PROCESSOS]])
        return lote.fechar(), pcs, limites

    def conferir_saidas(self, ler):
        self.assertEqual(len(ler("PANORAMA_TORRES.json")), 2)
        self.assertEqual(len(ler("PANORAMA_ANALISE_COMPONENTES.json")), 6)
        self.assertGreater(len(ler("historico_processos.json")), 0)
        self.assertTrue(ler("processos_atencao.json")["processos"])
        self.assertIn("kpis", ler("dashboard.json"))
        self.assertIn("torre", ler("PC1/latest.json"))
        self.assertEqual(ler("PC1/ultimas-24h.json")["schemaVersion"], 1)

    def test_fluxo_local_com_csv_produzido_pela_captura(self):
        self.assertEqual(list(limpeza.COLUNAS["hardware"]), captura.CABECALHO_HARDWARE)
        self.assertEqual(list(limpeza.COLUNAS["processos"]), captura.CABECALHO_PROCESSOS)
        with tempfile.TemporaryDirectory() as pasta:
            raiz = Path(pasta)
            lote, pcs, limites = self.criar_captura(raiz / "captura")
            contagens = limpeza.processar_pasta(raiz / "captura", raiz / "silver")
            self.assertEqual([c["invalidas"] for c in contagens], [0, 0])
            self.assertTrue(all("_LIMPEZA_" in c["chave"] for c in contagens))
            self.assertTrue(Path(lote["hardware"]).exists())
            with patch.object(tratamento, "carregar_dados_banco", return_value=(pcs, limites)), \
                 patch.object(tratamento, "PASTA_SILVER"), patch.object(tratamento, "PASTA_GOLD"), \
                 patch.object(tratamento, "PASTA_OURO"):
                resultado = tratamento.executar(
                    pasta_silver=str(raiz / "silver"), pasta_gold=str(raiz / "gold"),
                    referencia=contratos.AGORA)
            self.assertEqual(resultado["erros"], {})
            self.conferir_saidas(lambda nome: json.loads((raiz / "gold" / nome).read_text(encoding="utf-8")))

    def test_fluxo_s3_captura_para_prata(self):
        cliente = S3Pipeline()
        with tempfile.TemporaryDirectory() as pasta:
            lote, pcs, limites = self.criar_captura(pasta, cliente)
        self.assertTrue(all(enviado for chave, enviado in lote["s3"]))
        records = [{"eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
                    "s3": {"bucket": {"name": "teste"}, "object": {"key": quote_plus(chave)}}}
                   for chave, _ in lote["s3"]]
        resultado = limpeza.lambda_handler({"Records": records}, None, cliente)
        self.assertEqual(len(resultado["processados"]), 2)
        for arquivo in resultado["processados"]:
            self.assertEqual(arquivo["invalidas"], 0)
            self.assertEqual(arquivo["chave"], arquivo["origem"].replace("bronze/", "prata/", 1))
            self.assertIn(arquivo["origem"], cliente.objetos)
            self.assertIn(arquivo["chave"], cliente.objetos)
            registros = tratamento.ler_csv_texto(cliente.objetos[arquivo["chave"]].decode("utf-8-sig"))
            self.assertEqual(len(registros), arquivo["validas"])
        self.assertFalse(any(chave.startswith("silver/") for chave in cliente.objetos))


if __name__ == "__main__":
    unittest.main()
