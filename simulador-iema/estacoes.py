"""Estacoes da rede de qualidade do ar simuladas.

As oito da Grande Vitoria (prefixo RGV) sao as que o sistema monitora, com os
mesmos ids da API real (nao ha RGV7 nem RGV10). As seis da rede SUL existem so
para que o filtro do ClienteIema (Estacoes.ehGrandeVitoria) continue sendo
exercitado; ids e nomes delas sao ilustrativos.

As coordenadas sao aproximadas. O nivel base e o IQAr tipico da estacao fora de
episodios: estacoes perto do porto e da industria (Jardim Camburi, Enseada do
Sua, Laranjeiras) ficam um pouco mais altas.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Estacao:
    id: int
    codigo: str
    localizacao: str
    latitude: float
    longitude: float
    nivel_base: float
    poluente: str
    rede: str

    @property
    def descricao(self) -> str:
        return f"EMQAr - {self.codigo}"


ESTACOES: list[Estacao] = [
    Estacao(1, "RGV1", "Laranjeiras", -20.1955, -40.2550, 24.0, "MP10", "RGV"),
    Estacao(2, "RGV2", "Carapina", -20.2269, -40.2652, 21.0, "MP10", "RGV"),
    Estacao(3, "RGV3", "Jardim Camburi", -20.2673, -40.2683, 27.0, "MP10", "RGV"),
    Estacao(4, "RGV4", "Enseada do Suá", -20.3155, -40.2928, 25.0, "MP10", "RGV"),
    Estacao(5, "RGV5", "Vitória - Centro", -20.3195, -40.3380, 23.0, "MP2,5", "RGV"),
    Estacao(6, "RGV6", "Vila Velha - IBES", -20.3510, -40.3160, 19.0, "MP2,5", "RGV"),
    Estacao(8, "RGV8", "Vila Capixaba", -20.3290, -40.3920, 20.0, "MP2,5", "RGV"),
    Estacao(9, "RGV9", "Cidade Continental", -20.1860, -40.2210, 18.0, "O3", "RGV"),
    Estacao(11, "SUL1", "Ubu", -20.8020, -40.5930, 20.0, "MP10", "SUL"),
    Estacao(12, "SUL2", "Mãe-Bá", -20.7700, -40.6200, 19.0, "MP10", "SUL"),
    Estacao(13, "SUL3", "Anchieta - Centro", -20.8050, -40.6460, 17.0, "MP10", "SUL"),
    Estacao(14, "SUL4", "Iriri", -20.8300, -40.7000, 15.0, "O3", "SUL"),
    Estacao(15, "SUL5", "Meaípe", -20.7350, -40.5400, 16.0, "O3", "SUL"),
    Estacao(16, "SUL6", "Guarapari - Centro", -20.6720, -40.4990, 18.0, "MP2,5", "SUL"),
]

POR_ID: dict[int, Estacao] = {e.id: e for e in ESTACOES}

GRANDE_VITORIA: list[int] = [e.id for e in ESTACOES if e.rede == "RGV"]

# Concentracao aproximada a partir do IQAr, so para o campo "Valor" ter uma
# ordem de grandeza plausivel. Na faixa Boa (IQAr 0-40) os limites CONAMA sao
# 50 ug/m3 (MP10), 25 ug/m3 (MP2,5) e 100 ug/m3 (O3).
CONCENTRACAO_POR_PONTO = {"MP10": 50 / 40, "MP2,5": 25 / 40, "O3": 100 / 40}


def faixa(iqar: float) -> str:
    """Faixa do IQAr (CONAMA 506/2024), com os textos que Faixa.de() aceita."""
    if iqar <= 40:
        return "Boa"
    if iqar <= 80:
        return "Moderada"
    if iqar <= 120:
        return "Ruim"
    if iqar <= 200:
        return "Muito Ruim"
    return "Péssima"
