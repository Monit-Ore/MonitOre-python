"""Comparacao com o contrato original do Isaac, sem acessar AWS ou MySQL."""
import copy
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import test_tratamento_unificado as base

u = base.unificado
original = base.carregar("referencia_isaac", "etl_separada/isaac/etl_pipeline-isaac.py")
CFG = {"fuso": "America/Sao_Paulo", "horas_ouro": 24, "horas_processos": 6, "passo_processos_min": 5}


class TestIsaac(unittest.TestCase):
    def setUp(self):
        self.pcs, self.limites, self.hw, self.proc = base.fixtures()
        self.hw = [r for r in self.hw if r["PC_INDUSTRIAL"] == "PC1"]
        self.proc = [r for r in self.proc if r["PC_INDUSTRIAL"] == "PC1"]

    def test_campos_e_conversao_iguais_ao_original(self):
        for linha in self.hw:
            self.assertEqual(original.hw_para_contrato(linha, CFG["fuso"]),
                             u.isaac_hw_para_contrato(linha, CFG["fuso"]))
        for linha in self.proc:
            self.assertEqual(original.pr_para_contrato(linha, CFG["fuso"]),
                             u.isaac_pr_para_contrato(linha, CFG["fuso"]))
        registro = u.isaac_hw_para_contrato(self.hw[-1], CFG["fuso"])
        self.assertEqual(registro["dataHora"], "2026-11-28T15:00:00.000Z")

    def test_janelas_amostragem_duplicatas_e_rodadas(self):
        hw, proc = [], []
        # Mais de 24h de hardware e 6h de processos, com intervalos de 1 minuto.
        for minuto in range(26 * 60 + 1):
            dt = base.AGORA.replace(tzinfo=None) - timedelta(minutes=26*60-minuto)
            for linha, destino in ((self.hw[-1], hw), (self.proc[-1], proc)):
                destino.append({**linha, "DATA": dt.strftime("%d/%m/%Y"), "HORA": dt.strftime("%H:%M:%S")})
        hw = [original.hw_para_contrato(r, CFG["fuso"]) for r in hw]
        proc = [original.pr_para_contrato(r, CFG["fuso"]) for r in proc]
        existente = {"hardware": copy.deepcopy(hw[:10]), "processos": copy.deepcopy(proc[:10])}
        with patch.object(original, "datetime", base.Relogio), patch.object(u, "datetime", base.Relogio):
            esperado = original.montar_ouro("PC1", copy.deepcopy(hw + hw[-1:]),
                                           copy.deepcopy(proc + proc[-1:]), copy.deepcopy(existente), CFG)
            atual = u.isaac_montar_ouro("PC1", copy.deepcopy(hw + hw[-1:]),
                                       copy.deepcopy(proc + proc[-1:]), copy.deepcopy(existente), CFG)
        self.assertEqual(atual, esperado)
        self.assertEqual(len(atual["hardware"]), 24 * 60 + 1)
        self.assertEqual(len(atual["processos"]), 6 * 12 + 1)
        self.assertEqual([r["rodada"] for r in atual["hardware"]], list(range(1, 1442)))

    def test_componentes_desativados_e_processo_ocioso(self):
        hardware = {**self.hw[-1], "CPU_TOTAL_PCT": "", "RAM_TOTAL_PCT": "", "RAM_TOTAL_MB": "", "QTD_PROCESSOS": ""}
        self.assertEqual(u.isaac_hw_para_contrato(hardware, CFG["fuso"]), original.hw_para_contrato(hardware, CFG["fuso"]))
        for campos in ({"PID": "0"}, {"PROCESSO": "System Idle Process"},
                       {"PROC_DISCO_IO_MBS": "12.3", "PROC_CPU_ABSOLUTA_PCT": "240"}):
            registro = {**self.proc[-1], **campos}
            self.assertEqual(u.isaac_pr_para_contrato(registro, CFG["fuso"]), original.pr_para_contrato(registro, CFG["fuso"]))

    def test_publicacao_s3_merge_preserva_historico_e_erros(self):
        cliente = base.S3Memoria()
        hw = [{**self.hw[-1], "PC_INDUSTRIAL": "pc1"}]
        pr = [{**self.proc[-1], "PC_INDUSTRIAL": "pc1"}]
        with patch.object(u, "configuracao_isaac", return_value=CFG):
            self.assertEqual(u.gravar_saidas_isaac(hw, pr, cliente, "teste"), ["PC1/ultimas-24h.json"])
            chave = "gold/PC1/ultimas-24h.json"
            primeiro = json.loads(cliente.objetos[chave])
            u.gravar_saidas_isaac(hw, pr, cliente, "teste")
            segundo = json.loads(cliente.objetos[chave])
            self.assertEqual(primeiro["hardware"], segundo["hardware"])
            self.assertEqual(primeiro["processos"], segundo["processos"])
            self.assertEqual(segundo["hostname"], "PC1")
            hw[0]["HORA"] = "12:00:10"
            u.gravar_saidas_isaac(hw, [], cliente, "teste")
            self.assertEqual(len(json.loads(cliente.objetos[chave])["hardware"]), 2)
            with patch.object(cliente, "get_object", side_effect=base.ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")):
                with self.assertRaises(base.ClientError):
                    u.gravar_saidas_isaac(hw, pr, cliente, "teste")

    def test_publicacao_local_e_json_corrompido(self):
        with tempfile.TemporaryDirectory() as pasta, patch.object(u, "PASTA_GOLD", pasta), \
             patch.object(u, "configuracao_isaac", return_value=CFG):
            destino = Path(pasta) / "PC1" / "ultimas-24h.json"
            destino.parent.mkdir()
            destino.write_text("invalido", encoding="utf-8")
            u.gravar_saidas_isaac(self.hw, self.proc)
            dados = json.loads(destino.read_text(encoding="utf-8"))
            self.assertTrue(dados["hardware"])
            self.assertTrue(dados["processos"])

    def test_configuracoes_originais_e_valores_invalidos(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(u.configuracao_isaac(), CFG)
        with patch.dict(os.environ, {"HORAS_OURO": "48", "HORAS_PROCESSOS_OURO": "12", "PASSO_PROCESSOS_MIN": "0"}, clear=True):
            config = u.configuracao_isaac()
            self.assertEqual((config["horas_ouro"], config["horas_processos"], config["passo_processos_min"]), (48, 12, 0))
        for valor in ("-1", "NaN", "inf"):
            with patch.dict(os.environ, {"HORAS_OURO": valor}, clear=True):
                with self.assertRaises(ValueError):
                    u.configuracao_isaac()


if __name__ == "__main__":
    unittest.main()
