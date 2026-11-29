import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from test_tratamento_unificado import unificado as tratamento


class TestConfiguracaoLocal(unittest.TestCase):
    def test_env_dev_prioritario_sem_sobrescrever_ambiente(self):
        with tempfile.TemporaryDirectory() as pasta:
            raiz = Path(pasta)
            (raiz / ".env.dev").write_text(
                '\ufeff# configuracao ficticia\nDB_HOST=servidor-teste\nDB_PASSWORD="senha=ficticia"\n', encoding="utf-8")
            (raiz / ".env").write_text("DB_HOST=outro\nMYSQL_DATABASE=banco_teste\nDB_USER=usuario_teste\n", encoding="utf-8")
            with patch.object(tratamento, "RAIZ_PROJETO", raiz), \
                 patch.dict(os.environ, {"DB_USER": "usuario_ambiente"}, clear=True):
                tratamento.carregar_env()
                config = tratamento.configurar_banco()
                self.assertEqual(config["host"], "servidor-teste")
                self.assertEqual(config["user"], "usuario_ambiente")
                self.assertEqual(config["password"], "senha=ficticia")
                self.assertEqual(config["database"], "banco_teste")

    def test_main_carrega_env_antes_do_tratamento(self):
        with tempfile.TemporaryDirectory() as pasta:
            raiz = Path(pasta)
            (raiz / ".env").write_text(
                "DB_HOST=host_teste\nDB_USER=user_teste\nDB_PASSWORD=senha_teste\n", encoding="utf-8")

            def executar(**kwargs):
                self.assertEqual(tratamento.CONFIG_BANCO["password"], "senha_teste")
                self.assertEqual(tratamento.PASTA_SILVER, str(raiz / "silver"))
                return {"teste": "ok"}

            with patch.object(tratamento, "RAIZ_PROJETO", raiz), \
                 patch.dict(os.environ, {}, clear=True), \
                 patch.object(tratamento, "CONFIG_BANCO", {}), \
                 patch.object(tratamento, "PASTA_SILVER"), \
                 patch.object(tratamento, "PASTA_GOLD"), \
                 patch.object(tratamento, "PASTA_OURO"), \
                 patch.object(tratamento, "executar", side_effect=executar), \
                 patch.object(sys, "argv", ["tratamento_unificado.py"]):
                tratamento.main()


if __name__ == "__main__":
    unittest.main()
