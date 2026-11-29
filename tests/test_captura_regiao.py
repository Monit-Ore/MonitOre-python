import importlib.util
import os
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch

CAMINHO = Path(__file__).resolve().parents[1] / "etl unificada" / "captura_unificada.py"
spec = importlib.util.spec_from_file_location("captura_regiao", CAMINHO)
captura = importlib.util.module_from_spec(spec)
spec.loader.exec_module(captura)


class TestRegiaoS3(unittest.TestCase):
    def test_bucket_ausente_falha_antes_da_coleta(self):
        args = SimpleNamespace(hostname="PC_TESTE", sem_s3=False, bucket=None)
        with patch.dict(os.environ, {"S3_BUCKET": " "}, clear=True), \
             patch.object(captura, "consultar_configuracao_pc") as banco, \
             patch.object(captura, "criar_cliente_s3") as s3, \
             patch.object(captura, "LoteReal") as lote:
            with self.assertRaisesRegex(ValueError, "--bucket NOME_DO_BUCKET"):
                captura.executar_captura_real(args)
            banco.assert_not_called()
            s3.assert_not_called()
            lote.assert_not_called()

    def test_regiao_vazia_falha_com_orientacao(self):
        with patch.dict(os.environ, {"AWS_REGION": ""}, clear=True), \
             patch("boto3.session.Session") as sessao, patch("boto3.client") as cliente:
            sessao.return_value.region_name = ""
            with self.assertRaisesRegex(ValueError, "Defina AWS_REGION"):
                captura.criar_cliente_s3()
            cliente.assert_not_called()

    def test_ignora_regiao_vazia_e_usa_alternativas(self):
        for nome in ("AWS_DEFAULT_REGION", "S3_REGION"):
            with self.subTest(nome=nome), \
                 patch.dict(os.environ, {"AWS_REGION": "  ", nome: " sa-east-1 "}, clear=True), \
                 patch("boto3.client") as cliente:
                captura.criar_cliente_s3()
                cliente.assert_called_once_with("s3", region_name="sa-east-1")

    def test_regiao_do_perfil(self):
        with patch.dict(os.environ, {}, clear=True), \
             patch("boto3.session.Session") as sessao, patch("boto3.client") as cliente:
            sessao.return_value.region_name = "us-east-1"
            captura.criar_cliente_s3()
            cliente.assert_called_once_with("s3", region_name="us-east-1")

    def test_prioridade_aws_region_e_credenciais_temporarias(self):
        env = {"AWS_REGION": "us-east-1", "AWS_DEFAULT_REGION": "sa-east-1",
               "AWS_ACCESS_KEY_ID": "chave-ficticia", "AWS_SECRET_ACCESS_KEY": "segredo-ficticio",
               "AWS_SESSION_TOKEN": "token-ficticio"}
        with patch.dict(os.environ, env, clear=True), patch("boto3.client") as cliente:
            captura.criar_cliente_s3()
            cliente.assert_called_once_with(
                "s3", region_name="us-east-1", aws_access_key_id="chave-ficticia",
                aws_secret_access_key="segredo-ficticio", aws_session_token="token-ficticio")


if __name__ == "__main__":
    unittest.main()
