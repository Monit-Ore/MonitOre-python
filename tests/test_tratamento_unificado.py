"""Compara os contratos com os scripts originais, sem MySQL ou AWS."""
import copy
import csv
from datetime import datetime, timedelta, timezone
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from botocore.exceptions import ClientError

RAIZ = Path(__file__).resolve().parents[1]


def carregar(nome, caminho):
    spec = importlib.util.spec_from_file_location(nome, RAIZ / caminho)
    modulo = importlib.util.module_from_spec(spec)
    sys.modules[nome] = modulo
    spec.loader.exec_module(modulo)
    return modulo


config = carregar("pipeline_config", "etl_separada/arthur/pipeline_config-arthur.py")
unificado = carregar("tratamento_unificado", "etl unificada/tratamento_unificado.py")
jeff = carregar("referencia_jeff", "etl_separada/jeff/tratamento-jeff.py")
amanda = carregar("referencia_amanda", "etl_separada/amanda/tratamento-amanda.py")
duda = carregar("referencia_duda", "etl_separada/duda/tratamento-duda.py")
arthur = carregar("referencia_arthur", "etl_separada/arthur/tratamento-arthur.py")
FUSO = timezone(timedelta(hours=-3))
AGORA = datetime(2026, 11, 28, 12, 0, tzinfo=FUSO)


class Relogio(datetime):
    @classmethod
    def now(cls, tz=None):
        valor = AGORA.astimezone(tz) if tz else AGORA.replace(tzinfo=None)
        return cls.fromisoformat(valor.isoformat())


def fixtures():
    pcs = [{"id_pc_industrial": i, "hostname": f"PC{i}", "fk_torre": i,
            "codigo_torre": f"T{i}", "nome_torre": f"Torre {i}",
            "monitoramento_ativo": 1, "fk_mineradora": 1,
            "mineradora": "Mineradora Teste", "status_operacional": 1}
           for i in (1, 2)]
    limites = [{"fk_pc_industrial": i, "componente": c, "atencao": 70,
                "critico": 90, "limite_alerta_diario": 10}
               for i in (1, 2) for c in ("CPU", "RAM", "DISCO")]
    hardware, processos = [], []
    for dia in range(30):
        for rodada in range(1, 8):
            instante = AGORA.replace(tzinfo=None) - timedelta(days=29-dia, seconds=7-rodada)
            for i in (1, 2):
                base = {"RODADA": str(rodada), "PC_INDUSTRIAL": f"PC{i}",
                        "DATA": instante.strftime("%d/%m/%Y"),
                        "HORA": instante.strftime("%H:%M:%S")}
                hardware.append({**base, "CPU_TOTAL_PCT": str(95 if i == 1 else 20+dia),
                                 "RAM_TOTAL_PCT": "75", "RAM_TOTAL_MB": "8192",
                                 "DISCO_TOTAL_PCT": "30", "QTD_PROCESSOS": "2"})
                processos.append({**base, "PID": "123", "PROCESSO": "supervisor.exe",
                                  "PROC_CPU_ABSOLUTA_PCT": "192", "PROC_CPU_GLOBAL_PCT": "96",
                                  "PROC_RAM_PCT": "75", "PROC_RAM_MB": "6144"})
    return pcs, limites, hardware, processos


def texto_csv(linhas):
    saida = io.StringIO(newline="")
    writer = csv.DictWriter(saida, fieldnames=list(linhas[0]), delimiter=";")
    writer.writeheader()
    writer.writerows(linhas)
    return saida.getvalue()


class S3Memoria:
    def __init__(self, objetos=None):
        self.objetos = objetos or {}

    def get_object(self, **args):
        if args["Key"] not in self.objetos:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objetos[args["Key"]])}

    def put_object(self, **args):
        self.objetos[args["Key"]] = args["Body"]

    def get_paginator(self, nome):
        return self

    def paginate(self, **args):
        yield {"Contents": [{"Key": k} for k in self.objetos if k.startswith(args["Prefix"])]}

    def upload_fileobj(self, arquivo, bucket, chave, **kwargs):
        self.objetos[chave] = arquivo.read()


class TestContratos(unittest.TestCase):
    def setUp(self):
        self.pcs, self.limites, self.hw, self.proc = fixtures()
        self.mapa = unificado.montar_mapa_pcs(self.pcs)
        self.lim = unificado.montar_mapa_limites(self.limites)

    def test_jeff_payload_completo(self):
        registros = [r for r in self.hw if r["PC_INDUSTRIAL"] == "PC1"]
        argumentos = (registros, self.mapa, self.lim, "captura", AGORA.isoformat(), "PC1")
        with patch.object(jeff, "datetime", Relogio), patch.object(unificado, "datetime", Relogio):
            self.assertEqual(jeff.construir_payload(*argumentos), unificado.construir_payload_torre(*argumentos))

    def test_amanda_json_e_historico(self):
        referencia = {}
        with patch.object(amanda, "carregar_silver_processos", return_value=(self.proc, [], None)), \
             patch.object(amanda, "carregar_dados_banco", return_value=(self.pcs, self.limites)), \
             patch.object(amanda, "gravar_gold", side_effect=lambda saidas, *args: referencia.update(saidas)), \
             patch.object(amanda, "registrar_tempo", return_value="fixo"), \
             patch.object(sys, "argv", ["tratamento-amanda.py", "--local"]):
            amanda.main()
        processos = unificado.enriquecer_processos(copy.deepcopy(self.proc), self.mapa)
        with patch.object(unificado, "registrar_tempo", return_value="fixo"):
            principal, historico = unificado.construir_saida_processos(processos, self.lim)
        self.assertEqual(principal, referencia["processos_atencao.json"])
        for esperado, atual in zip(referencia["historico_processos.json"], historico, strict=True):
            self.assertEqual(esperado, {chave: atual[chave] for chave in esperado})

    def test_duda_dois_jsons_todos_os_campos(self):
        pcs = unificado.montar_configuracoes_panorama(self.pcs, self.limites)
        with tempfile.TemporaryDirectory() as pasta:
            caminho = Path(pasta) / "teste_LIMPEZA_HARDWARE.csv"
            caminho.write_text(texto_csv(self.hw), encoding="utf-8")
            medias, ultimas = duda.carregar_leituras(Path(pasta), pcs, AGORA.replace(tzinfo=None))
            esperado = duda.calcular_analises(pcs, medias, ultimas, AGORA.replace(tzinfo=None))
        atual = unificado.construir_saidas_panorama(
            self.pcs, self.limites, [("teste_hardware.csv", texto_csv(self.hw))], AGORA.replace(tzinfo=None))
        for nome in esperado:
            colunas, linhas = esperado[nome]
            self.assertEqual(atual[nome][0], colunas)
            self.assertEqual([duda.registro_para_json(r, colunas) for r in linhas],
                             [unificado.registro_para_json(r, colunas) for r in atual[nome][1]])

    def test_arthur_todos_os_jsons(self):
        hardware = list(arthur.enriquecer_hardware(copy.deepcopy(self.hw), self.mapa, set()))
        processos = list(arthur.enriquecer_processos(copy.deepcopy(self.proc), self.mapa))
        ultimas, rankings = {}, {}
        for processo in processos:
            arthur.atualizar_top_processos(processo, ultimas, rankings)
        top = arthur.formatar_top_processos(rankings)
        cliente = S3Memoria()

        def silver(c, conf, mapa, arquivo):
            arquivo.write(json.dumps(processos).encode())
            arquivo.seek(0)
            return hardware, set(), len(processos), top

        with tempfile.TemporaryDirectory() as temporarios, \
             patch.object(arthur, "TemporaryFile", side_effect=lambda **kw: tempfile.TemporaryFile(mode="w+b", dir=temporarios)), \
             patch.object(arthur, "datetime", Relogio), \
             patch.object(arthur, "registrar_tempo", return_value=AGORA.isoformat()), \
             patch.object(arthur, "fuso_capturas", return_value=FUSO), \
             patch.object(arthur, "configuracao_s3", return_value={"bucket": "teste"}), \
             patch.object(arthur, "cliente_s3", return_value=cliente), \
             patch.object(arthur, "chave_s3", side_effect=lambda camada, nome: f"{camada}/{nome}"), \
             patch.object(arthur, "carregar_dados_banco", return_value=(self.pcs, self.limites)), \
             patch.object(arthur, "carregar_silver", side_effect=silver):
            arthur.lambda_handler({}, None)
        hw, proc, top, _ = unificado.carregar_silver_completo(
            [("h_hardware.csv", texto_csv(self.hw))], [("p_processos.csv", texto_csv(self.proc))], self.mapa)
        with patch.object(unificado, "registrar_tempo", return_value=AGORA.isoformat()):
            atual = unificado.construir_saidas_gerenciais(hw, top, self.mapa, self.lim, AGORA)
        for nome, dados in atual.items():
            self.assertEqual(dados, json.loads(cliente.objetos[f"gold/{nome}"]), nome)
        historico = unificado.gerar_historico_processos_unificado(proc, self.lim)
        for esperado, registro in zip(processos, historico, strict=True):
            self.assertEqual(esperado, {chave: registro[chave] for chave in esperado})

    def test_lote_s3_publica_todos_sem_escrita_local(self):
        cliente = S3Memoria({
            "silver/PC1/2026/11/28/PC1_20261128-150000_hardware.csv": texto_csv(self.hw).encode(),
            "silver/PC1/2026/11/28/PC1_20261128-150000_processos.csv": texto_csv(self.proc).encode(),
        })
        with patch.object(unificado, "carregar_dados_banco", return_value=(self.pcs, self.limites)), \
             patch.object(unificado, "datetime", Relogio), \
             patch.object(unificado.os, "makedirs", side_effect=AssertionError("escrita local")):
            resposta = unificado.lambda_handler({"bucket": "teste"}, None, cliente)
        self.assertFalse(resposta["body"]["erros"])
        nomes = {k.removeprefix("gold/") for k in cliente.objetos if k.startswith("gold/")}
        self.assertTrue({"PANORAMA_TORRES.json", "PANORAMA_ANALISE_COMPONENTES.json",
                         "processos_atencao.json", "historico_processos.json", "dashboard.json",
                         "status_pcs.json", "status_torres.json", "historico_hardware.json",
                         "resumo_hardware.json", "saude_mineradoras.json", "alertas.json",
                         "alertas_diarios.json", "processos_destaque.json", "resumo_gerencial.json"} <= nomes)
        self.assertIn("PC1/latest.json", nomes)
        self.assertIn("PC2/latest.json", nomes)
        self.assertIn("PC1/ultimas-24h.json", nomes)
        self.assertIn("PC2/ultimas-24h.json", nomes)

    def test_erro_parcial_falha_invocacao(self):
        with patch.object(unificado, "listar_arquivos_silver", return_value=[("x_hardware.csv", texto_csv(self.hw))]), \
             patch.object(unificado, "carregar_dados_banco", return_value=(self.pcs, self.limites)), \
             patch.object(unificado, "gravar_torre_em_lote", side_effect=OSError("S3 indisponivel")), \
             patch.object(unificado, "gravar_saida_flat"), patch.object(unificado, "gravar_panorama"):
            with self.assertRaises(RuntimeError):
                unificado.executar()

    def test_eventos_s3_disparam_um_lote_por_bucket(self):
        registros = [{"eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
                      "s3": {"bucket": {"name": "teste"}, "object": {"key": chave}}}
                     for chave in ("silver/PC_hardware.csv", "silver/PC_processos.csv",
                                   "gold/PANORAMA_TORRES.json", "bronze/PC_hardware.csv")]
        with patch.object(unificado, "lote_handler", return_value={"body": "ok"}) as lote:
            resposta = unificado.lambda_handler({"Records": registros}, None, "cliente")
        lote.assert_called_once_with({"bucket": "teste"}, None, "cliente")
        self.assertEqual(resposta["processados"], ["ok"])

    def test_latest_preserva_captura_mais_recente(self):
        texto = texto_csv([r for r in self.hw if r["PC_INDUSTRIAL"] == "PC1"])
        arquivos = [("PC1_20261128-150000_hardware.csv", texto),
                    ("PC1_20261028-150000_hardware.csv", texto)]
        cliente = S3Memoria()
        unificado.gravar_torre_em_lote(arquivos, self.mapa, self.lim, cliente, "teste")
        ultimo = json.loads(cliente.objetos["gold/PC1/latest.json"])
        self.assertEqual(ultimo["capturadoEm"], "2026-11-28T15:00:00Z")

    def test_panorama_sem_leituras_mantem_contrato(self):
        pcs = unificado.montar_configuracoes_panorama(self.pcs, self.limites)
        esperado = duda.calcular_analises(pcs, {}, {}, AGORA.replace(tzinfo=None))
        atual = unificado.calcular_analises_panorama(pcs, {}, {}, AGORA.replace(tzinfo=None))
        self.assertEqual(esperado, atual)


if __name__ == "__main__":
    unittest.main()
