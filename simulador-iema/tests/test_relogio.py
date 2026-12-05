from datetime import datetime, timedelta

import pytest

from relogio import RelogioVirtual

INICIO = datetime(2026, 11, 22, 0, 0)
PRESENTE = datetime(2026, 11, 29, 12, 30)


class Tempo:
    """Relogio monotonico controlado pelo teste."""

    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def relogio(tempo, segundos_por_hora=5):
    return RelogioVirtual(INICIO, segundos_por_hora, relogio_real=lambda: PRESENTE, monotonico=tempo)


def test_cada_hora_simulada_passa_em_poucos_segundos():
    tempo = Tempo()
    r = relogio(tempo)
    tempo.t = 12.5                      # 2,5 horas simuladas
    assert r.agora() == INICIO + timedelta(hours=2.5)
    assert r.hora_atual() == INICIO + timedelta(hours=2)


def test_nunca_passa_do_presente():
    tempo = Tempo()
    r = relogio(tempo)
    tempo.t = 10_000_000
    assert r.agora() == PRESENTE
    assert r.alcancou_presente()


def test_mudar_a_velocidade_nao_faz_o_tempo_pular():
    tempo = Tempo()
    r = relogio(tempo)
    tempo.t = 10                        # 2 h
    r.ajustar_velocidade(1)             # agora 1 s por hora
    assert r.agora() == INICIO + timedelta(hours=2)
    tempo.t = 13                        # +3 h na velocidade nova
    assert r.agora() == INICIO + timedelta(hours=5)


def test_pausa_congela_o_relogio():
    tempo = Tempo()
    r = relogio(tempo)
    tempo.t = 5
    r.pausar()
    tempo.t = 500
    assert r.agora() == INICIO + timedelta(hours=1)
    r.retomar()
    tempo.t = 510
    assert r.agora() == INICIO + timedelta(hours=3)


def test_velocidade_precisa_ser_positiva():
    with pytest.raises(ValueError):
        relogio(Tempo(), segundos_por_hora=0)
