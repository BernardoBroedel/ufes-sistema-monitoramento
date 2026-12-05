"""Cenarios roteirizados: episodios aplicados por cima da linha de base.

Cada cenario e um arquivo JSON em cenarios/. As horas sao relativas ao inicio do
cenario, em intervalos [de, ate):

    {
      "nome": "estagnacao",
      "descricao": "...",
      "duracao_horas": 12,
      "clima":    [{"de": 0, "ate": 12, "vento": 4.5, "direcao": 200, "chuva": 0}],
      "estacoes": {"4": [{"de": 0, "ate": 2, "iqar": [36, 47]},
                         {"de": 2, "ate": 9, "iqar": 52},
                         {"de": 0, "ate": 3, "delta": [0, 15]}]},
      "offline":  {"8": [{"de": 0, "ate": 4}]}
    }

- "iqar": valor absoluto (numero) ou rampa [inicio, fim] ao longo do intervalo;
- "delta": soma a linha de base, tambem numero ou rampa;
- "clima": sobrescreve vento, direcao e/ou chuva (cada campo e opcional; vento
  aceita rampa);
- "offline": a estacao responde no formato de estacao fora do ar.
"""

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path


def _valor(spec, de: int, ate: int, offset: int) -> float:
    """Numero fixo ou rampa linear [a, b] do primeiro ao ultimo hora do intervalo."""
    if isinstance(spec, (int, float)):
        return float(spec)
    a, b = spec
    passos = max(1, ate - de - 1)
    return a + (b - a) * (offset - de) / passos


@dataclass(frozen=True)
class Segmento:
    de: int
    ate: int
    dados: dict

    def cobre(self, offset: int) -> bool:
        return self.de <= offset < self.ate

    def valor(self, campo: str, offset: int) -> float:
        return _valor(self.dados[campo], self.de, self.ate, offset)


@dataclass(frozen=True)
class Cenario:
    nome: str
    descricao: str
    duracao_horas: int
    clima: list[Segmento] = field(default_factory=list)
    estacoes: dict[int, list[Segmento]] = field(default_factory=dict)
    offline: dict[int, list[Segmento]] = field(default_factory=dict)

    @staticmethod
    def de_json(dados: dict) -> "Cenario":
        def segmentos(lista):
            return [Segmento(s["de"], s["ate"], s) for s in lista]

        return Cenario(
            nome=dados["nome"],
            descricao=dados.get("descricao", ""),
            duracao_horas=int(dados["duracao_horas"]),
            clima=segmentos(dados.get("clima", [])),
            estacoes={int(k): segmentos(v) for k, v in dados.get("estacoes", {}).items()},
            offline={int(k): segmentos(v) for k, v in dados.get("offline", {}).items()},
        )


def carregar(pasta: Path) -> dict[str, Cenario]:
    cenarios = {}
    for arquivo in sorted(pasta.glob("*.json")):
        c = Cenario.de_json(json.loads(arquivo.read_text(encoding="utf-8")))
        cenarios[c.nome] = c
    return cenarios


def estacao_offline(id_estacao: int, horas: int) -> Cenario:
    """Cenario avulso para POST /sim/estacao/{id}/offline."""
    return Cenario(
        nome=f"offline-manual-{id_estacao}",
        descricao=f"estacao {id_estacao} fora do ar por {horas} h (disparo manual)",
        duracao_horas=horas,
        offline={id_estacao: [Segmento(0, horas, {})]},
    )


@dataclass(frozen=True)
class Agendado:
    cenario: Cenario
    inicio: datetime

    def offset(self, hora: datetime) -> int | None:
        """Horas desde o inicio do cenario, ou None se ele nao esta ativo nesta hora."""
        h = int((hora - self.inicio) / timedelta(hours=1))
        if hora < self.inicio or h >= self.cenario.duracao_horas:
            return None
        return h

    @property
    def fim(self) -> datetime:
        return self.inicio + timedelta(hours=self.cenario.duracao_horas)
