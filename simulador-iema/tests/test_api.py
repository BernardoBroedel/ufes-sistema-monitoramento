"""Contrato HTTP: as respostas tem o formato exato que o ClienteIema e o
ClienteOpenMeteo (Java) leem."""

from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app import criar_app
from conftest import INICIO
from simulador import Configuracao

CAMPOS_MAPA = {"IdEstacao", "Descricao", "Localizacao", "Latitude", "Longitude",
               "Poluente", "Valor", "Iqa", "Faixa", "DataHora"}
FAIXAS = {"Boa", "Moderada", "Ruim", "Muito Ruim", "Péssima"}


@pytest.fixture
def sim(criar_sim, tempo):
    s = criar_sim()
    tempo.t = 5 * 60                     # relogio em INICIO + 60 h
    return s


@pytest.fixture
def cliente(sim):
    return TestClient(criar_app(Configuracao(agenda=""), sim))


def test_mapa_tem_as_14_estacoes_no_formato_do_iema(cliente):
    estacoes = cliente.get("/api/mapa").json()
    assert len(estacoes) == 14
    assert all(set(e) == CAMPOS_MAPA for e in estacoes)
    assert {e["IdEstacao"] for e in estacoes} >= {1, 2, 3, 4, 5, 6, 8, 9}

    e = next(x for x in estacoes if x["IdEstacao"] == 4)
    assert e["Descricao"] == "EMQAr - RGV4"
    assert e["Faixa"] in FAIXAS
    assert isinstance(e["Iqa"], float)
    # LocalDateTime.parse do Java: ISO com segundos, hora do relogio virtual
    assert datetime.fromisoformat(e["DataHora"]) == INICIO + timedelta(hours=60)


def test_estacao_offline_sai_no_formato_de_estacao_fora_do_ar(cliente, sim):
    sim.derrubar(8, 3)                   # a partir da proxima hora
    sim.relogio._monotonico.t += 5       # avanca uma hora
    e = next(x for x in cliente.get("/api/mapa").json() if x["IdEstacao"] == 8)
    assert e["Poluente"] is None
    assert e["Valor"] is None
    assert e["Iqa"] == 0
    assert e["Faixa"] is None
    assert e["DataHora"] == "0001-01-01T00:00:00"


def test_historico_por_estacao_tem_48_horas_por_poluente(cliente):
    poluentes = cliente.get("/api/mapa/4").json()
    assert [p["Poluente"] for p in poluentes] == ["MP10", "O3"]
    for p in poluentes:
        assert len(p["DataHora"]) == len(p["ValorIqa"]) == len(p["FaixaIQA"]) == 48
        assert all(isinstance(v, str) for v in p["ValorIqa"]), "a API real manda texto"
        float(p["ValorIqa"][0])
    assert poluentes[0]["DataHora"][-1] == (INICIO + timedelta(hours=60)).isoformat()


def test_historico_de_estacao_inexistente_e_404(cliente):
    assert cliente.get("/api/mapa/99").status_code == 404


def test_forecast_current_no_formato_da_open_meteo(cliente):
    r = cliente.get("/v1/forecast", params={
        "latitude": -20.3155, "longitude": -40.3128,
        "current": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "timezone": "America/Sao_Paulo"}).json()
    atual = r["current"]
    assert set(atual) == {"time", "temperature_2m", "precipitation",
                          "wind_speed_10m", "wind_direction_10m"}
    assert atual["time"] == "2026-11-24T12:00"       # INICIO + 60 h, sem segundos
    assert isinstance(atual["wind_direction_10m"], int)


def test_forecast_hourly_cobre_os_dias_pedidos(cliente):
    r = cliente.get("/v1/forecast", params={
        "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "past_days": 2, "forecast_days": 1}).json()
    h = r["hourly"]
    assert len(h["time"]) == len(h["wind_speed_10m"]) == 49
    assert h["time"][-1] == "2026-11-24T12:00"


def test_forecast_sem_parametros_e_400(cliente):
    assert cliente.get("/v1/forecast").status_code == 400


def test_disparar_cenario_aparece_na_agenda(cliente):
    r = cliente.post("/sim/cenario/estagnacao")
    assert r.status_code == 200
    assert r.json()["inicio"] == (INICIO + timedelta(hours=61)).isoformat()
    agenda = cliente.get("/sim/estado").json()["agenda"]
    assert [(a["cenario"], a["situacao"]) for a in agenda] == [("estagnacao", "agendado")]


def test_cenario_inexistente_e_404(cliente):
    assert cliente.post("/sim/cenario/nao-existe").status_code == 404


def test_lista_os_cenarios_disponiveis(cliente):
    nomes = {c["nome"] for c in cliente.get("/sim/cenarios").json()}
    assert nomes == {"estagnacao", "estacao-offline", "subida-rapida", "mudanca-faixa",
                     "pluma", "lacuna-critica", "episodio-regional"}


def test_velocidade_e_pausa(cliente):
    assert cliente.post("/sim/velocidade", params={"segundos_por_hora": 2}).json()["segundosPorHora"] == 2
    assert cliente.post("/sim/pausa").json()["pausado"] is True
    assert cliente.post("/sim/retomar").json()["pausado"] is False
    assert cliente.post("/sim/velocidade", params={"segundos_por_hora": 0}).status_code == 422
