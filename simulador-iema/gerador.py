"""Linha de base: o comportamento "normal" de cada estacao e do clima.

Tudo e funcao deterministica de (semente, estacao, hora): a mesma semente gera os
mesmos numeros, o que deixa o ensaio da apresentacao igual ao dia da aula e
permite testar o simulador.

IQAr de uma estacao numa hora:
    nivel base da estacao x perfil diurno x efeito do clima + ruido AR(1)

- perfil diurno: picos as 8h e as 18h (transito), vale de madrugada;
- ruido AR(1): autocorrelacionado, para a serie nao "pular" de hora em hora
  (ruido independente faria a F1, subida em 3 h, disparar o tempo todo);
- efeito do clima: vento forte dilui, chuva lava (o efeito some aos poucos nas
  8 h seguintes), calmaria acumula um pouco.

Com essa base quase tudo fica na faixa Boa, como na realidade. Os episodios vem
dos cenarios (cenarios.py).
"""

import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta

# Calibrado contra a F1 (subida > 3 pontos em 3 h): sem cenario nenhum, a linha
# de base gera de 13 a 28 alertas de F1 em 48 h nas 8 estacoes, conforme a
# semente. Nas 48 h reais usadas na calibracao da etapa 1 foram 12. Com ruido e
# perfil diurno mais fortes passava de 70, e a F1 viraria ruido no painel.
PHI = 0.85      # memoria do ruido AR(1)
SIGMA = 0.8     # desvio do choque de cada hora (desvio estacionario ~1,5 ponto)


@dataclass(frozen=True)
class Clima:
    vento: float        # km/h, a 10 m
    direcao: int        # graus de onde o vento vem (0 = N, 90 = E)
    chuva: float        # mm na hora
    temperatura: float  # graus C


def _sino(hora: float, centro: float, largura: float) -> float:
    d = abs(hora - centro)
    d = min(d, 24 - d)
    return math.exp(-(d * d) / (2 * largura * largura))


def perfil_diurno(hora: int) -> float:
    return (1.0
            + 0.07 * _sino(hora, 8, 2.0)
            + 0.09 * _sino(hora, 18, 2.5)
            - 0.05 * _sino(hora, 3, 3.0))


def fator_clima(clima: Clima, chuva_recente: float) -> float:
    """chuva_recente: chuva das ultimas horas, ponderada (ver Simulador.leitura)."""
    fator = 1.0
    if clima.vento > 10:
        fator *= max(0.6, 1 - (clima.vento - 10) * 0.01)
    elif clima.vento < 5:
        fator *= 1 + (5 - clima.vento) * 0.03
    if chuva_recente > 0:
        fator *= 1 - min(0.3, chuva_recente * 0.05)
    return fator


class Gerador:
    def __init__(self, semente: int, origem: datetime):
        self.semente = semente
        self.origem = origem
        self._ruido: dict[int, list[float]] = {}

    def _rng(self, *partes) -> random.Random:
        # random.Random(str) e deterministico entre execucoes (nao depende do
        # PYTHONHASHSEED), ao contrario de hash().
        return random.Random(":".join(str(p) for p in (self.semente, *partes)))

    def _indice(self, hora: datetime) -> int:
        return max(0, int((hora - self.origem) / timedelta(hours=1)))

    def ruido(self, estacao: int, hora: datetime) -> float:
        serie = self._ruido.setdefault(estacao, [])
        alvo = self._indice(hora)
        while len(serie) <= alvo:
            anterior = serie[-1] if serie else 0.0
            choque = self._rng("ruido", estacao, len(serie)).gauss(0, SIGMA)
            serie.append(PHI * anterior + choque)
        return serie[alvo]

    def clima(self, hora: datetime) -> Clima:
        """Brisa do mar de NE a tarde, vento fraco de NW a noite, chuva rara."""
        h = hora.hour
        rng = self._rng("clima", self._indice(hora))
        vento = max(0.5, 7 + 6 * _sino(h, 15, 3.5) + rng.gauss(0, 1.2))
        if 10 <= h <= 20:
            direcao = int(45 + rng.gauss(0, 15)) % 360
        else:
            direcao = int(300 + rng.gauss(0, 25)) % 360
        temperatura = 23 + 5 * math.sin(2 * math.pi * (h - 9) / 24) + rng.gauss(0, 0.5)
        return Clima(round(vento, 1), direcao, self.chuva(hora), round(temperatura, 1))

    def chuva(self, hora: datetime) -> float:
        """Cerca de um dia em cada sete tem um evento de chuva de 2 a 4 horas."""
        dia = self._rng("chuva", hora.date().isoformat())
        if dia.random() >= 0.15:
            return 0.0
        inicio = dia.randint(0, 20)
        duracao = dia.randint(2, 4)
        intensidade = dia.uniform(1.0, 5.0)
        if inicio <= hora.hour < inicio + duracao:
            return round(intensidade, 1)
        return 0.0

    def iqar(self, estacao: int, nivel_base: float, hora: datetime,
             clima: Clima, chuva_recente: float) -> float:
        valor = (nivel_base * perfil_diurno(hora.hour) * fator_clima(clima, chuva_recente)
                 + self.ruido(estacao, hora))
        return round(max(3.0, valor), 1)
