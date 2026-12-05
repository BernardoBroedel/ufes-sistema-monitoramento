from datetime import datetime

import pytest

from relogio import RelogioVirtual
from simulador import Configuracao, Simulador

INICIO = datetime(2026, 11, 22, 0, 0)
PRESENTE = datetime(2026, 11, 29, 12, 30)


class Tempo:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


@pytest.fixture
def tempo():
    return Tempo()


@pytest.fixture
def criar_sim(tempo):
    """Fabrica de simuladores com relogio controlado e sem agenda automatica."""

    def fabrica(semente=42, agenda=""):
        relogio = RelogioVirtual(INICIO, 5, relogio_real=lambda: PRESENTE, monotonico=tempo)
        return Simulador.criar(Configuracao(semente=semente, agenda=agenda), relogio)

    return fabrica
