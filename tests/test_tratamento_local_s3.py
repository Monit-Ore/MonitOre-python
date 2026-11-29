"""Lote executado localmente: CSVs Prata do S3 -> JSONs Gold no S3."""
import io
import json
import os
import unittest
from unittest.mock import patch

import test_tratamento_unificado as base

tratamento = base.unificado


class S3Lote(base.S3Memoria):
    def __init__(self, objetos):
        super().__init__(objetos)
        self.listagens = []
        self.leituras = []
        self.gravacoes = []

    def paginate(self, **args):
        self.listagens.append(args)
        chaves = sorted(k for k in self.objetos if k.startswith(args["Prefix"]))
        for chave in chaves:
            yield {"Contents": [{"Key": chave}]}

    def get_object(self, **args):
        self.leituras.append(args["Key"])
        return super().get_object(**args)

    def put_object(self, **args):
        self.gravacoes.append(args["Key"])
        super().put_object(**args)


class TestTratamentoLocalS3(unittest.TestCase):
    def test_comando_local_prata_para_gold_com_todas_as_dashboards(self):
        pcs, limites, hw, proc = base.fixtures()
        chave = "prata/PC teste/28-11-2026_12-00-00_CAPTURA_HARDWARE.csv"
        originais = {
            chave: base.texto_csv(hw).encode("utf-8-sig"),
            chave.replace("_HARDWARE.csv", "_PROCESSOS.csv"): base.texto_csv(proc).encode("utf-8-sig"),
            "prata/outro.csv": b"nao e captura",
            "bronze/ignorado_hardware.csv": b"bronze nao deve ser lido",
            "silver/ignorado_hardware.csv": b"silver nao deve ser lido",
        }
        cliente = S3Lote(dict(originais))
        with patch.object(tratamento, "criar_cliente_s3", return_value=cliente), \
             patch.object(tratamento, "carregar_dados_banco", return_value=(pcs, limites)) as banco, \
             patch.object(tratamento, "datetime", base.Relogio), \
             patch.object(tratamento, "carregar_env"), \
             patch.object(tratamento, "CONFIG_BANCO", {}), \
             patch.object(tratamento, "PASTA_SILVER"), \
             patch.object(tratamento, "PASTA_GOLD"), \
             patch.object(tratamento, "PASTA_OURO"), \
             patch.object(tratamento.os, "makedirs", side_effect=AssertionError("escrita local")), \
             patch("builtins.print"):
            tratamento.main(["--bucket", "teste", "--data-referencia", "2026-11-28"])
        banco.assert_called_once()
        self.assertEqual([c["Prefix"] for c in cliente.listagens], ["prata/"])
        self.assertEqual(set(c for c in cliente.leituras if c.endswith(".csv")),
                         {chave, chave.replace("_HARDWARE.csv", "_PROCESSOS.csv")})
        for nome in ("PANORAMA_TORRES.json", "PANORAMA_ANALISE_COMPONENTES.json",
                     "processos_atencao.json", "historico_processos.json",
                     "historico_hardware.json", "resumo_hardware.json", "status_pcs.json",
                     "status_torres.json", "saude_mineradoras.json", "alertas.json",
                     "alertas_diarios.json", "processos_destaque.json", "resumo_gerencial.json",
                     "dashboard.json", "PC1/latest.json", "PC2/latest.json",
                     "PC1/ultimas-24h.json", "PC2/ultimas-24h.json"):
            self.assertIsNotNone(json.loads(cliente.objetos[f"gold/{nome}"]))
        self.assertTrue(all(k.startswith("gold/") and k.endswith(".json") for k in cliente.gravacoes))
        for nome, conteudo in originais.items():
            self.assertEqual(cliente.objetos[nome], conteudo)

    def test_sem_capturas_nao_publica_jsons_vazios(self):
        cliente = S3Lote({"prata/outro.csv": b"ignorado"})
        with patch("builtins.print"), self.assertRaisesRegex(FileNotFoundError, "s3://teste/prata/"):
            tratamento.executar(origem="s3", cliente=cliente, bucket="teste", prefixo_silver="prata/")
        self.assertEqual(cliente.gravacoes, [])

    def test_opcoes_s3_e_compatibilidade_com_variavel_bucket(self):
        with patch.object(tratamento, "carregar_env"), \
             patch.object(tratamento, "CONFIG_BANCO", {}), \
             patch.object(tratamento, "PASTA_SILVER"), \
             patch.object(tratamento, "PASTA_GOLD"), \
             patch.object(tratamento, "PASTA_OURO"), \
             patch.dict(os.environ, {"S3_BUCKET": "bucket-env"}, clear=True), \
             patch.object(tratamento, "criar_cliente_s3", return_value=object()), \
             patch.object(tratamento, "executar", return_value={}) as executar, \
             patch("builtins.print"), patch("sys.stderr", new_callable=io.StringIO):
            tratamento.main(["--s3", "--prefixo-prata", "prata/PC1/", "--sem-banco"])
            self.assertEqual(executar.call_args.kwargs["origem"], "s3")
            self.assertEqual(executar.call_args.kwargs["bucket"], "bucket-env")
            self.assertEqual(executar.call_args.kwargs["prefixo_silver"], "prata/PC1/")
            self.assertTrue(executar.call_args.kwargs["sem_banco"])
            for args in (["--bucket", "teste", "--prefixo-prata", "bronze/"],
                         ["--bucket", "teste", "--gold", "pasta-local"]):
                with self.subTest(args=args), self.assertRaises(SystemExit) as erro:
                    tratamento.main(args)
                self.assertEqual(erro.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
