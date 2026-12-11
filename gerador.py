"""Gera lotes JSON sintéticos no grão data × hora × bandeira × resposta."""

from argparse import ArgumentParser
from datetime import date, timedelta
import json
import os
from pathlib import Path
import random
from tempfile import NamedTemporaryFile


BANDEIRAS = ("Viva", "Blaster Card")
RESPOSTAS = (
    ("00", "aprovada"),
    ("51", "negada"),
    ("55", "negada"),
    ("76", "negada"),
    ("03", "negada"),
    ("05", "negada"),
    ("91", "timeout"),
)
PESOS_RESPOSTA = (85, 6, 3, 2, 1, 2, 1)
PESOS_NEGADAS_ALTAS = (25, 42, 14, 8, 4, 6, 1)
PESOS_SEMANA = (0.90, 0.93, 0.96, 1.00, 1.12, 1.28, 0.81)
CURVA_HORARIA = (
    8, 5, 4, 3, 3, 5, 10, 22, 34, 58, 86, 88,
    65, 71, 76, 81, 89, 97, 103, 109, 81, 57, 33, 17,
)
CURVA_SEXTA = (
    8, 5, 4, 3, 3, 5, 10, 22, 34, 55, 79, 79,
    59, 65, 69, 73, 80, 87, 119, 135, 114, 59, 33, 17,
)
CURVA_DOMINGO = (
    8, 5, 4, 3, 3, 5, 10, 22, 34, 53, 73, 89,
    103, 106, 78, 39, 19, 13, 11, 10, 9, 8, 7, 6,
)
CURVA_VESPERA_NATAL = (
    8, 5, 4, 3, 3, 5, 10, 25, 52, 91, 126, 210,
    150, 100, 31, 18, 12, 9, 8, 7, 6, 6, 5, 5,
)
CENARIOS = ("normal", "volume_baixo", "valor_zerado", "negadas_altas")


def perfil_volume(dia, feriados):
    """Escolhe o multiplicador diário e a distribuição das faixas de hora."""
    primeiro_maio = date(dia.year, 5, 1)
    segundo_domingo = primeiro_maio + timedelta(
        days=(6 - primeiro_maio.weekday()) % 7 + 7
    )
    if dia == segundo_domingo - timedelta(days=1):
        return 1.70, CURVA_HORARIA
    if (dia.month, dia.day) == (12, 24):
        return 1.39, CURVA_VESPERA_NATAL
    if dia in feriados or dia.weekday() == 6:
        return PESOS_SEMANA[6], CURVA_DOMINGO
    if dia.weekday() == 4:
        return PESOS_SEMANA[4], CURVA_SEXTA
    return PESOS_SEMANA[dia.weekday()], CURVA_HORARIA


def repartir(total, pesos):
    """Distribui números inteiros preservando exatamente a soma."""
    soma = sum(pesos)
    cotas = [total * peso / soma for peso in pesos]
    inteiros = [int(cota) for cota in cotas]
    ordem = sorted(
        range(len(cotas)), key=lambda i: cotas[i] - inteiros[i], reverse=True
    )
    for indice in ordem[: total - sum(inteiros)]:
        inteiros[indice] += 1
    return inteiros


def gerar_lote(dia, semente=42, cenario="normal", feriados=()):
    if cenario not in CENARIOS:
        raise ValueError(f"Cenário desconhecido: {cenario}")

    sorteio = random.Random(f"{semente}:{dia.isoformat()}")
    multiplicador, pesos_hora = perfil_volume(dia, feriados)
    volume_esperado = round(700_000 * multiplicador)
    volume = round(volume_esperado * sorteio.uniform(0.985, 1.015))
    if cenario == "volume_baixo":
        volume = round(volume_esperado * 0.30)

    quotas_por_hora = repartir(volume, pesos_hora)
    pesos_resposta = (
        PESOS_NEGADAS_ALTAS if cenario == "negadas_altas" else PESOS_RESPOSTA
    )
    linhas = []

    for hora, quantidade_hora in enumerate(quotas_por_hora):
        participacao_viva = sorteio.uniform(0.47, 0.53)
        quotas_por_bandeira = repartir(
            quantidade_hora, (participacao_viva, 1 - participacao_viva)
        )
        for bandeira, quantidade_bandeira in zip(
            BANDEIRAS, quotas_por_bandeira, strict=True
        ):
            pesos = [peso * sorteio.uniform(0.95, 1.05) for peso in pesos_resposta]
            quotas_por_resposta = repartir(quantidade_bandeira, pesos)
            for (codigo, status), quantidade in zip(
                RESPOSTAS, quotas_por_resposta, strict=True
            ):
                if quantidade == 0:
                    continue
                ticket_centavos = sorteio.randint(10_000, 18_000)
                valor_autorizado = quantidade * ticket_centavos
                if status != "aprovada" or cenario == "valor_zerado":
                    valor_autorizado = 0
                linhas.append({
                    "hora": hora,
                    "bandeira": bandeira,
                    "codigo_resposta": codigo,
                    "status": status,
                    "quantidade": quantidade,
                    "valor_autorizado_centavos": valor_autorizado,
                })

    return {
        "lote_id": f"autorizacoes-{dia.isoformat()}",
        "data_referencia": dia.isoformat(),
        "versao_formato": 1,
        "quantidade_linhas": len(linhas),
        "quantidade_autorizacoes": volume,
        "registros": linhas,
    }


def gravar_lote(lote, destino):
    destino.mkdir(parents=True, exist_ok=True)
    arquivo = destino / f"{lote['lote_id']}.json"
    conteudo = json.dumps(lote, ensure_ascii=False, indent=2) + "\n"
    saida = NamedTemporaryFile(dir=destino, delete=False)
    temporario = Path(saida.name)
    try:
        with saida:
            saida.write(conteudo.encode("utf-8"))
        # No Windows, rename recusa um destino existente. No Linux, link tem essa garantia.
        if os.name == "nt":
            temporario.rename(arquivo)
        else:
            os.link(temporario, arquivo)
    except FileExistsError:
        if arquivo.read_text(encoding="utf-8") != conteudo:
            raise FileExistsError(
                f"{arquivo} já contém outro lote para essa data. Use outro destino."
            ) from None
    finally:
        temporario.unlink(missing_ok=True)
    return arquivo


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--inicio", type=date.fromisoformat, required=True)
    parser.add_argument("--fim", type=date.fromisoformat)
    parser.add_argument("--semente", type=int, default=42)
    parser.add_argument("--cenario", choices=CENARIOS, default="normal")
    parser.add_argument(
        "--feriado", type=date.fromisoformat, action="append", default=[],
        help="Data com perfil de domingo. Repita para indicar várias datas.",
    )
    parser.add_argument("--destino", type=Path, default=Path("dados-gerados"))
    args = parser.parse_args()
    fim = args.fim or args.inicio
    if fim < args.inicio:
        parser.error("--fim deve ser igual ou posterior a --inicio")
    if fim != args.inicio and args.cenario != "normal":
        parser.error("cenários de falha devem ser gerados para um dia por vez")

    dias = (fim - args.inicio).days + 1
    feriados = set(args.feriado)
    for deslocamento in range(dias):
        dia = args.inicio + timedelta(days=deslocamento)
        gravar_lote(gerar_lote(dia, args.semente, args.cenario, feriados), args.destino)
    print(f"{dias} lote(s) disponível(is) em {args.destino}")


if __name__ == "__main__":
    main()
