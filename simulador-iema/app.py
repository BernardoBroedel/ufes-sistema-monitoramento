"""API HTTP do simulador (FastAPI).

Rotas que imitam as APIs reais, no mesmo formato:
    GET  /api/mapa             snapshot das 14 estacoes (IEMA)
    GET  /api/mapa/{id}        ~48 h de serie por poluente (IEMA)
    GET  /v1/forecast          clima atual e/ou horario (Open-Meteo)

Rotas de controle, so do simulador:
    GET  /sim/estado           hora virtual, velocidade, agenda de cenarios
    GET  /sim/cenarios         cenarios disponiveis
    POST /sim/cenario/{nome}   dispara um cenario a partir da proxima hora
    POST /sim/estacao/{id}/offline?horas=4
    POST /sim/velocidade?segundos_por_hora=5
    POST /sim/pausa | /sim/retomar
    POST /sim/reiniciar        volta o relogio ao inicio (mesma semente)

A documentacao interativa (Swagger) fica em /docs: da para disparar os cenarios
por ali, na frente da turma.

Execucao: py main.py   (ou: py -m uvicorn app:app --port 8000)
"""

from fastapi import FastAPI, HTTPException, Query

from estacoes import POR_ID
from simulador import Configuracao, Simulador


def criar_app(cfg: Configuracao, sim: Simulador | None = None) -> FastAPI:
    estado = {"sim": sim or Simulador.criar(cfg)}

    app = FastAPI(
        title="Simulador da API do IEMA",
        description=("Imita a API de qualidade do ar do IEMA e a Open-Meteo com um relogio "
                     "virtual acelerado, para o sistema de monitoramento receber muitas horas "
                     "de dados em poucos minutos. Dados GERADOS, nao reais."),
        version="1.0",
    )

    def atual() -> Simulador:
        return estado["sim"]

    # ------------------------------------------------------------ APIs imitadas

    @app.get("/api/mapa", tags=["IEMA"])
    def mapa():
        return atual().mapa()

    @app.get("/api/mapa/{id_estacao}", tags=["IEMA"])
    def historico(id_estacao: int):
        if id_estacao not in POR_ID:
            raise HTTPException(404, f"estacao {id_estacao} inexistente")
        return atual().historico(id_estacao)

    @app.get("/v1/forecast", tags=["Open-Meteo"])
    def forecast(latitude: float | None = None, longitude: float | None = None,
                 current: str | None = None, hourly: str | None = None,
                 past_days: int = 0, forecast_days: int = 0, timezone: str | None = None):
        if not current and not hourly:
            raise HTTPException(400, "informe current=... e/ou hourly=...")
        return atual().forecast(current=bool(current), hourly=bool(hourly), past_days=past_days)

    # ------------------------------------------------------------ controle

    @app.get("/", tags=["Simulador"])
    def raiz():
        return {"simulador": "IEMA + Open-Meteo", "docs": "/docs", "estado": atual().estado()}

    @app.get("/sim/estado", tags=["Simulador"])
    def ver_estado():
        return atual().estado()

    @app.get("/sim/cenarios", tags=["Simulador"])
    def listar_cenarios():
        return [{"nome": c.nome, "descricao": c.descricao, "duracaoHoras": c.duracao_horas}
                for c in atual().cenarios.values()]

    @app.post("/sim/cenario/{nome}", tags=["Simulador"])
    def disparar(nome: str):
        try:
            ag = atual().agendar(nome)
        except KeyError:
            raise HTTPException(404, f"cenario '{nome}' inexistente; veja /sim/cenarios")
        return {"cenario": nome, "inicio": ag.inicio.isoformat(), "fim": ag.fim.isoformat()}

    @app.post("/sim/estacao/{id_estacao}/offline", tags=["Simulador"])
    def derrubar(id_estacao: int, horas: int = Query(4, ge=1, le=72)):
        if id_estacao not in POR_ID:
            raise HTTPException(404, f"estacao {id_estacao} inexistente")
        ag = atual().derrubar(id_estacao, horas)
        return {"estacao": id_estacao, "inicio": ag.inicio.isoformat(), "fim": ag.fim.isoformat()}

    @app.post("/sim/velocidade", tags=["Simulador"])
    def velocidade(segundos_por_hora: float = Query(..., gt=0)):
        atual().relogio.ajustar_velocidade(segundos_por_hora)
        return atual().estado()

    @app.post("/sim/pausa", tags=["Simulador"])
    def pausa():
        atual().relogio.pausar()
        return atual().estado()

    @app.post("/sim/retomar", tags=["Simulador"])
    def retomar():
        atual().relogio.retomar()
        return atual().estado()

    @app.post("/sim/reiniciar", tags=["Simulador"])
    def reiniciar():
        """Recomeca do inicio, com a mesma semente e a agenda padrao.

        Os dados se repetem, entao o dedup do ProdutorIema os descartaria: apague
        o arquivo de dedup do modo simulado (saida/.dedup-sim) antes de continuar.
        """
        estado["sim"] = Simulador.criar(cfg)
        return atual().estado()

    return app


app = criar_app(Configuracao.do_ambiente())
