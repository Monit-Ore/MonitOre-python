"""Verifica o artefato de deploy e a execucao do handler com S3 simulado."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch
import zipfile

import test_tratamento_unificado as base

RAIZ = Path(__file__).resolve().parents[1]
ARQUIVO_ZIP = RAIZ / "lambda" / "tratamento_unificado.zip"
lambda_tratamento = base.carregar("lambda_tratamento", "lambda/tratamento_unificado.py")


class TestLambdaTratamento(unittest.TestCase):
    def test_pacote_sincronizado_sem_arquivos_locais_ou_nativos(self):
        original = (RAIZ / "etl unificada" / "tratamento_unificado.py").read_bytes()
        self.assertEqual((RAIZ / "lambda" / "tratamento_unificado.py").read_bytes(), original)
        with zipfile.ZipFile(ARQUIVO_ZIP) as pacote:
            nomes = pacote.namelist()
            self.assertIn("mysql/connector/connection.py", nomes)
            self.assertEqual(pacote.read("tratamento_unificado.py"), original)
            info = json.loads(pacote.read("pacote-tratamento.json"))
            self.assertEqual(info["sha256"], hashlib.sha256(original).hexdigest())
            self.assertEqual(info["handler"], "tratamento_unificado.lambda_handler")
            self.assertFalse(any(Path(nome).suffix.lower() in (".dll", ".pyd", ".so", ".pem", ".pyc")
                                 or ".env" in nome or "__pycache__" in nome for nome in nomes))

    def test_zip_importa_mysql_sem_pacotes_do_python_local(self):
        # -I -S exclui site-packages; boto3/botocore sao fornecidos pelo runtime.
        codigo = '''
import sys, types
sys.path.insert(0, sys.argv[1])
sys.modules['boto3'] = types.ModuleType('boto3')
sys.modules['botocore'] = types.ModuleType('botocore')
excecoes = types.ModuleType('botocore.exceptions')
excecoes.ClientError = type('ClientError', (Exception,), {})
sys.modules['botocore.exceptions'] = excecoes
import tratamento_unificado as modulo
import mysql.connector
assert sys.argv[1] in mysql.connector.__file__
assert not mysql.connector.HAVE_CEXT
assert modulo.configurar_banco()['use_pure'] is True
assert callable(modulo.lambda_handler)
conexao = mysql.connector.connection.MySQLConnection()
assert conexao is not None
print('ZIP importa; conector Python puro disponivel')
'''
        resultado = subprocess.run([sys.executable, "-I", "-S", "-c", codigo, str(ARQUIVO_ZIP)],
                                   capture_output=True, text=True, timeout=30)
        self.assertEqual(resultado.returncode, 0, resultado.stderr)

    def test_handler_deploy_silver_para_gold_com_todas_as_dashboards(self):
        pcs, limites, hw, proc = base.fixtures()
        hardware = "silver/PC1/2026/11/28/PC1_20261128-150000_hardware.csv"
        processos = hardware.replace("_hardware.csv", "_processos.csv")
        cliente = base.S3Memoria({hardware: base.texto_csv(hw).encode(), processos: base.texto_csv(proc).encode()})
        evento = {"Records": [
            {"eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
             "s3": {"bucket": {"name": "teste"}, "object": {"key": chave}}}
            for chave in (processos, hardware)
        ]}
        with patch.object(lambda_tratamento, "carregar_dados_banco", return_value=(pcs, limites)), \
             patch.object(lambda_tratamento, "datetime", base.Relogio), \
             patch.object(lambda_tratamento, "carregar_env", side_effect=AssertionError("leitura de .env")), \
             patch.object(lambda_tratamento.os, "makedirs", side_effect=AssertionError("escrita local")), \
             patch.object(lambda_tratamento.tempfile, "NamedTemporaryFile", side_effect=AssertionError("arquivo local")):
            resposta = lambda_tratamento.lambda_handler(evento, None, cliente)
        self.assertEqual(len(resposta["processados"]), 1)
        self.assertEqual(resposta["processados"][0]["erros"], {})
        for nome in ("PANORAMA_TORRES.json", "PANORAMA_ANALISE_COMPONENTES.json", "processos_atencao.json",
                     "historico_processos.json", "historico_hardware.json", "resumo_hardware.json",
                     "status_pcs.json", "status_torres.json", "saude_mineradoras.json", "alertas.json",
                     "alertas_diarios.json", "processos_destaque.json", "resumo_gerencial.json", "dashboard.json",
                     "PC1/latest.json", "PC1/ultimas-24h.json", "PC2/ultimas-24h.json"):
            self.assertIn(f"gold/{nome}", cliente.objetos)
            self.assertIsNotNone(json.loads(cliente.objetos[f"gold/{nome}"]))


if __name__ == "__main__":
    unittest.main()
