"""Comportamento dos dados gerados: linha de base realista e cenarios que
disparam exatamente as situacoes de interesse do sistema Java."""

from datetime import timedelta

from conftest import INICIO
from estacoes import GRANDE_VITORIA, POR_ID

HORAS_7_DIAS = [INICIO + timedelta(hours=h) for h in range(7 * 24)]


def serie(sim, id_estacao, horas):
    return [sim.leitura(POR_ID[id_estacao], h) for h in horas]


def tem_estagnacao(sim, id_estacao, horas, n=6, iqar=40.0, vento=8.0):
    """Mesma regra da F4: n horas consecutivas acima do limite, vento medio
    abaixo do maximo e nenhuma chuva."""
    seguidas = []
    for h in horas:
        l = sim.leitura(POR_ID[id_estacao], h)
        seguidas = seguidas + [h] if l is not None and l.iqar > iqar else []
        if len(seguidas) >= n:
            janela = seguidas[-n:]
            climas = [sim.clima(x) for x in janela]
            if (sum(c.vento for c in climas) / n < vento
                    and sum(c.chuva for c in climas) == 0):
                return True
    return False


def test_mesma_semente_gera_os_mesmos_dados(criar_sim):
    hora = INICIO + timedelta(hours=37)
    assert criar_sim(semente=7).mapa(hora) == criar_sim(semente=7).mapa(hora)
    assert criar_sim(semente=7).mapa(hora) != criar_sim(semente=8).mapa(hora)


def test_linha_de_base_fica_quase_toda_em_boa(criar_sim):
    sim = criar_sim()
    leituras = [l for e in GRANDE_VITORIA for l in serie(sim, e, HORAS_7_DIAS)]
    assert all(l is not None for l in leituras), "sem cenario, nenhuma estacao cai"
    boas = sum(1 for l in leituras if l.faixa == "Boa")
    assert boas / len(leituras) >= 0.9


def test_linha_de_base_nao_gera_estagnacao_sozinha(criar_sim):
    sim = criar_sim()
    assert not any(tem_estagnacao(sim, e, HORAS_7_DIAS) for e in GRANDE_VITORIA)


def test_serie_nao_pula_de_hora_em_hora(criar_sim):
    sim = criar_sim()
    valores = [l.iqar for l in serie(sim, 3, HORAS_7_DIAS)]
    saltos = [abs(b - a) for a, b in zip(valores, valores[1:])]
    assert sum(saltos) / len(saltos) < 4.0


def test_linha_de_base_nao_inunda_a_f1(criar_sim):
    """F1 = subida de mais de 3 pontos em 3 h. Nas 48 h reais da calibracao da
    etapa 1 foram 12 alertas; a linha de base tem que ficar na mesma ordem."""
    for semente in (42, 7, 99):
        sim = criar_sim(semente=semente)
        disparos = 0
        for e in GRANDE_VITORIA:
            v = [l.iqar for l in serie(sim, e, HORAS_7_DIAS)]
            disparos += sum(1 for a, b in zip(v, v[3:]) if b - a > 3)
        por_48h = disparos * 48 / len(HORAS_7_DIAS)
        assert 5 <= por_48h <= 40, f"semente {semente}: {por_48h:.0f} alertas de F1 em 48 h"


def test_cenario_de_estagnacao_satisfaz_a_regra_da_f4(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=10)
    sim.agendar("estagnacao", inicio)
    horas = [inicio + timedelta(hours=k) for k in range(12)]

    assert tem_estagnacao(sim, 4, horas)
    acima = [l.iqar > 40 for l in serie(sim, 4, horas)]
    assert sum(acima) >= 8
    assert not acima[0], "comeca abaixo do limite: a F1 e a F2 tambem disparam"


def test_cenario_de_estagnacao_nao_contamina_as_outras_estacoes(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=10)
    sim.agendar("estagnacao", inicio)
    horas = [inicio + timedelta(hours=k) for k in range(12)]
    outras = [e for e in GRANDE_VITORIA if e != 4]
    assert not any(tem_estagnacao(sim, e, horas) for e in outras)


def test_cenario_offline_derruba_a_estacao_por_4_horas(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=30)
    sim.agendar("estacao-offline", inicio)
    situacao = [sim.leitura(POR_ID[8], inicio + timedelta(hours=k)) is None for k in range(-1, 5)]
    assert situacao == [False, True, True, True, True, False]


def test_cenario_de_subida_rapida_sobe_mais_de_3_pontos_em_3_horas(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=4)
    sim.agendar("subida-rapida", inicio)
    valores = [l.iqar for l in serie(sim, 3, [inicio + timedelta(hours=k) for k in range(7)])]
    assert max(b - a for a, b in zip(valores, valores[3:])) > 3


def test_cenario_de_mudanca_de_faixa_passa_por_moderada_e_ruim(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=40)
    sim.agendar("mudanca-faixa", inicio)
    faixas = [l.faixa for l in serie(sim, 4, [inicio + timedelta(hours=k) for k in range(10)])]
    assert faixas[0] == "Boa"
    assert "Moderada" in faixas and "Ruim" in faixas
    assert not tem_estagnacao(sim, 4, [inicio + timedelta(hours=k) for k in range(10)]), \
        "brisa forte: mudanca de faixa sem estagnacao"


def episodios(sim, id_estacao, horas, limite=40.0):
    """Intervalos [inicio, fim) de horas seguidas acima do limite (como a sessao da F5/F6)."""
    resultado, inicio = [], None
    for h in horas + [horas[-1] + timedelta(hours=1)]:
        l = sim.leitura(POR_ID[id_estacao], h) if h in horas else None
        acima = l is not None and l.iqar > limite
        if acima and inicio is None:
            inicio = h
        if not acima and inicio is not None:
            resultado.append((inicio, h))
            inicio = None
    return resultado


def test_cenario_de_pluma_tem_episodios_que_se_sobrepoem_na_direcao_do_vento(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=46)
    sim.agendar("pluma", inicio)
    horas = [inicio + timedelta(hours=k) for k in range(11)]
    jc, = episodios(sim, 3, horas)
    ens, = episodios(sim, 4, horas)
    ctr, = episodios(sim, 5, horas)
    # OVERLAPS: A comeca antes, B comeca antes de A terminar, A termina antes de B
    for a, b in ((jc, ens), (ens, ctr)):
        assert a[0] < b[0] < a[1] < b[1]
    assert sim.clima(ens[0]).direcao == 55          # brisa de NE, empurrando para SW
    assert not any(tem_estagnacao(sim, e, horas) for e in GRANDE_VITORIA), "vento forte: sem F4"


def test_cenario_de_lacuna_derruba_jardim_camburi_durante_o_episodio_da_vizinha(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=60)
    sim.agendar("lacuna-critica", inicio)
    horas = [inicio + timedelta(hours=k) for k in range(14)]
    assert all(sim.leitura(POR_ID[3], h) is None for h in horas)
    (ep_inicio, ep_fim), = episodios(sim, 4, horas)
    assert horas[0] < ep_inicio and ep_fim < horas[-1], "offline CONTAINS o episodio"
    assert not tem_estagnacao(sim, 4, horas), "brisa moderada: sem F4"


def test_cenario_regional_tem_5_de_8_estacoes_ruins_na_mesma_hora(criar_sim):
    sim = criar_sim()
    inicio = INICIO + timedelta(hours=80)
    sim.agendar("episodio-regional", inicio)
    for k in range(3):
        leituras = [sim.leitura(POR_ID[e], inicio + timedelta(hours=k)) for e in GRANDE_VITORIA]
        ruins = [l for l in leituras if l.iqar > 40]
        assert len(ruins) == 5 and 2 * len(ruins) >= len(leituras)
    assert max(l.iqar for l in leituras) > 80, "a Enseada chega a Ruim: severidade ALTA"


def test_cenarios_da_agenda_padrao_nao_se_sobrepoem(criar_sim):
    sim = criar_sim(agenda=__import__("simulador").AGENDA_PADRAO)
    agenda = sorted(sim.agenda, key=lambda a: a.inicio)
    assert [a.cenario.nome for a in agenda] == ["subida-rapida", "estagnacao", "estacao-offline",
                                                "mudanca-faixa", "pluma", "lacuna-critica",
                                                "episodio-regional"]
    for anterior, proximo in zip(agenda, agenda[1:]):
        assert anterior.fim <= proximo.inicio


def test_agenda_padrao_e_lida_da_configuracao(criar_sim):
    sim = criar_sim(agenda="estagnacao@10, estacao-offline@30")
    assert [(a.cenario.nome, a.inicio) for a in sim.agenda] == [
        ("estagnacao", INICIO + timedelta(hours=10)),
        ("estacao-offline", INICIO + timedelta(hours=30)),
    ]


def test_derrubar_estacao_comeca_na_proxima_hora(criar_sim, tempo):
    sim = criar_sim()
    tempo.t = 5 * 3                      # relogio em INICIO + 3 h
    sim.derrubar(2, 2)
    assert sim.leitura(POR_ID[2], INICIO + timedelta(hours=3)) is not None
    assert sim.leitura(POR_ID[2], INICIO + timedelta(hours=4)) is None
    assert sim.leitura(POR_ID[2], INICIO + timedelta(hours=5)) is None
    assert sim.leitura(POR_ID[2], INICIO + timedelta(hours=6)) is not None
