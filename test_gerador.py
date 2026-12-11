from datetime import date, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from gerador import gerar_lote, gravar_lote


class GeradorTest(unittest.TestCase):
    DIA = date(2026, 1, 4)

    @staticmethod
    def por_hora(lote):
        volumes = [0] * 24
        for registro in lote["registros"]:
            volumes[registro["hora"]] += registro["quantidade"]
        return volumes

    def test_semana_tipica_tem_perfis_especificos_por_dia(self):
        dias = [self.DIA + timedelta(days=i) for i in range(7)]
        lotes = [gerar_lote(dia) for dia in dias]
        volumes = [lote["quantidade_autorizacoes"] for lote in lotes]
        self.assertEqual(volumes, sorted(volumes))

        segunda = self.por_hora(lotes[1])
        sexta = self.por_hora(lotes[5])
        sabado = self.por_hora(lotes[6])
        domingo = self.por_hora(lotes[0])
        self.assertGreater(segunda[11], segunda[12])
        self.assertGreater(segunda[15], segunda[14])
        self.assertGreater(segunda[8], max(segunda[:7]))
        self.assertEqual(segunda.index(max(segunda)), 19)
        self.assertAlmostEqual(
            segunda[19] / sum(segunda), sabado[19] / sum(sabado), delta=0.00001
        )
        self.assertGreater(sum(sexta[18:21]) / sum(sexta), sum(segunda[18:21]) / sum(segunda))
        self.assertEqual(domingo.index(max(domingo)), 13)
        self.assertLess(domingo[16], domingo[8])

        feriado = self.por_hora(gerar_lote(dias[1], feriados={dias[1]}))
        self.assertAlmostEqual(feriado[13] / sum(feriado), domingo[13] / sum(domingo), delta=0.00001)

    def test_recorde_diario_e_horario_acontecem_em_datas_diferentes(self):
        primeiro_dia = date(2025, 1, 1)
        volumes_diarios = {}
        maior_hora = (0, primeiro_dia, 0)
        for deslocamento in range(365):
            dia = primeiro_dia + timedelta(days=deslocamento)
            lote = gerar_lote(dia)
            volumes_diarios[dia] = lote["quantidade_autorizacoes"]
            for hora, volume in enumerate(self.por_hora(lote)):
                maior_hora = max(maior_hora, (volume, dia, hora))
        self.assertEqual(max(volumes_diarios, key=volumes_diarios.get), date(2025, 5, 10))
        self.assertEqual(maior_hora[1:], (date(2025, 12, 24), 11))
        vespera = self.por_hora(gerar_lote(date(2025, 12, 24)))
        self.assertLess(vespera[14], vespera[13] / 2)

    def test_lote_reproduzivel_com_chave_unica_e_totais_conciliados(self):
        lote = gerar_lote(self.DIA, semente=5)
        self.assertEqual(lote, gerar_lote(self.DIA, semente=5))
        self.assertNotEqual(lote, gerar_lote(self.DIA, semente=6))
        linhas = lote["registros"]
        chaves = {
            (r["hora"], r["bandeira"], r["codigo_resposta"]) for r in linhas
        }
        self.assertEqual(len(linhas), len(chaves))
        self.assertEqual(len(linhas), lote["quantidade_linhas"])
        self.assertLessEqual(len(linhas), 336)
        self.assertEqual(sum(r["quantidade"] for r in linhas), lote["quantidade_autorizacoes"])
        self.assertEqual({r["hora"] for r in linhas}, set(range(24)))
        aprovadas = sum(r["quantidade"] for r in linhas if r["status"] == "aprovada")
        self.assertAlmostEqual(aprovadas / lote["quantidade_autorizacoes"], 0.85, delta=0.01)

    def test_cenarios_distinguem_dado_invalido_de_anomalia_operacional(self):
        normal = gerar_lote(self.DIA)
        volume_baixo = gerar_lote(self.DIA, cenario="volume_baixo")
        self.assertAlmostEqual(
            volume_baixo["quantidade_autorizacoes"] / normal["quantidade_autorizacoes"],
            0.30,
            delta=0.02,
        )
        zerado = gerar_lote(self.DIA, cenario="valor_zerado")
        self.assertEqual(zerado["quantidade_autorizacoes"], normal["quantidade_autorizacoes"])
        self.assertTrue(all(r["valor_autorizado_centavos"] == 0 for r in zerado["registros"]))
        pico = gerar_lote(self.DIA, cenario="negadas_altas")
        self.assertEqual(pico["quantidade_autorizacoes"], normal["quantidade_autorizacoes"])
        negadas = sum(r["quantidade"] for r in pico["registros"] if r["status"] == "negada")
        timeout = sum(r["quantidade"] for r in pico["registros"] if r["status"] == "timeout")
        self.assertGreater(negadas / (pico["quantidade_autorizacoes"] - timeout), 0.70)
        for registro in pico["registros"]:
            self.assertEqual(
                registro["valor_autorizado_centavos"] > 0, registro["status"] == "aprovada"
            )

    def test_reenvio_preserva_arquivo_e_conflito_nao_sobrescreve(self):
        with TemporaryDirectory() as pasta:
            destino = Path(pasta)
            lote = gerar_lote(self.DIA)
            caminho = gravar_lote(lote, destino)
            self.assertEqual(caminho, gravar_lote(lote, destino))
            with self.assertRaises(FileExistsError):
                gravar_lote(gerar_lote(self.DIA, cenario="volume_baixo"), destino)
            self.assertEqual(json.loads(caminho.read_text(encoding="utf-8")), lote)
            self.assertEqual(list(destino.iterdir()), [caminho])


if __name__ == "__main__":
    unittest.main()
