"""Ponto de entrada: py main.py [opcoes]

    --porta 8000               porta HTTP
    --host 127.0.0.1           use 0.0.0.0 dentro do Docker
    --segundos-por-hora 5      tempo real de uma hora simulada
    --dias-atras 7             onde o relogio virtual comeca
    --semente 42               mesma semente, mesmos dados
    --agenda "estagnacao@10,pluma@30"
                               cenarios automaticos (horas depois do inicio);
                               padrao: os 7 cenarios, F1 a F7 em ~7 min;
                               --agenda "" desliga
"""

import argparse

import uvicorn

from app import criar_app
from simulador import AGENDA_PADRAO, Configuracao


def main() -> None:
    p = argparse.ArgumentParser(description="Simulador da API do IEMA e da Open-Meteo")
    p.add_argument("--porta", type=int, default=8000)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--segundos-por-hora", type=float, default=5.0)
    p.add_argument("--dias-atras", type=float, default=7.0)
    p.add_argument("--semente", type=int, default=42)
    p.add_argument("--agenda", default=AGENDA_PADRAO)
    a = p.parse_args()

    cfg = Configuracao(semente=a.semente, segundos_por_hora=a.segundos_por_hora,
                       dias_atras=a.dias_atras, agenda=a.agenda)
    app = criar_app(cfg)
    base = f"http://localhost:{a.porta}"

    print(f"simulador-iema | 1 hora simulada = {a.segundos_por_hora:g} s | "
          f"inicio {a.dias_atras:g} dias atras | semente {a.semente}")
    print(f"  agenda: {a.agenda or '(nenhuma)'}")
    print(f"  {base}/api/mapa   {base}/v1/forecast   {base}/docs")
    print("  no Java: -Diema.base.url=" + base + "/api/mapa"
          + " -Dclima.base.url=" + base + "/v1/forecast\n")

    uvicorn.run(app, host=a.host, port=a.porta, log_level="warning")


if __name__ == "__main__":
    main()
