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
ARQUIVO_ZIP = RAIZ / "lambda" / "tratamento_unificado_prata_ouro.zip"
lambda_tratamento = base.carregar("lambda_tratamento", "lambda/tratamento_unificado.py")


class TestLambdaTratamento(unittest.TestCase):
    def test_log_de_entrada_aparece_antes_de_criar_cliente(self):
        with patch.object(lambda_tratamento, "criar_cliente_s3", side_effect=TimeoutError("simulado")), \
             patch("builtins.print") as log:
            with self.assertRaises(TimeoutError):
                lambda_tratamento.lambda_handler({"bucket": "teste"}, None)
        self.assertEqual(log.call_args_list[0].args[0], "[INICIO-V2] Handler de tratamento iniciado")
        self.assertEqual(log.call_args_list[1].args[0], "[INICIO-V2] Criando cliente S3")
        self.assertTrue(all(chamada.kwargs["flush"] for chamada in log.call_args_list))

    def test_s3_tem_tempo_de_espera_e_tentativas_limitados(self):
        with patch.object(lambda_tratamento.boto3, "client") as cliente:
            lambda_tratamento.criar_cliente_s3()
        config = cliente.call_args.kwargs["config"]
        self.assertEqual(config.connect_timeout, 5)
        self.assertEqual(config.read_timeout, 20)
        self.assertEqual(config.retries["total_max_attempts"], 2)

    def test_pacote_sincronizado_sem_arquivos_locais_ou_nativos(self):
        original = (RAIZ / "etl unificada" / "tratamento_unificado.py").read_text(
            encoding="utf-8-sig").replace("silver/", "prata/").replace("gold/", "ouro/").replace(
                '"silver"', '"prata"').replace('"gold"', '"ouro"').replace(
                    "silver -> gold", "prata -> ouro").encode("utf-8")
        self.assertEqual((RAIZ / "lambda" / "tratamento_unificado.py").read_bytes(), original)
        with zipfile.ZipFile(ARQUIVO_ZIP) as pacote:
            nomes = pacote.namelist()
            self.assertIn("mysql/connector/connection.py", nomes)
            self.assertEqual(pacote.read("tratamento_unificado.py"), original)
            info = json.loads(pacote.read("pacote-tratamento.json"))
            self.assertEqual(info["sha256"], hashlib.sha256(original).hexdigest())
            self.assertEqual(info["handler"], "tratamento_unificado.lambda_handler")
            self.assertEqual(info["prefixos"], {"entrada": "prata/", "saida": "ouro/"})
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

    def test_handler_deploy_prata_para_ouro_com_todas_as_dashboards(self):
        pcs, limites, hw, proc = base.fixtures()
        hardware = "prata/28-11-2026_20-37-14_CAPTURA_HARDWARE.csv"
        processos = hardware.replace("_HARDWARE.csv", "_PROCESSOS.csv")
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
            self.assertIn(f"ouro/{nome}", cliente.objetos)
            self.assertIsNotNone(json.loads(cliente.objetos[f"ouro/{nome}"]))
        self.assertFalse(any(chave.startswith(("silver/", "gold/")) for chave in cliente.objetos))


if __name__ == "__main__":
    unittest.main()
