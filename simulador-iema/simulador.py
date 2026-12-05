"""Nucleo do simulador: junta relogio, linha de base e cenarios, e monta as
respostas no formato das APIs reais.

Os formatos seguem exatamente o que o lado Java le:
- /api/mapa e /api/mapa/{id}: ClienteIema (PascalCase, estacao offline com
  Poluente nulo, Iqa 0 e DataHora 0001-01-01T00:00:00);
- /v1/forecast: ClienteOpenMeteo (blocos "current" e "hourly").
"""

import os
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import cenarios as cen
from estacoes import CONCENTRACAO_POR_PONTO, ESTACOES, POR_ID, Estacao, faixa
from gerador import Clima, Gerador
from relogio import RelogioVirtual, agora_real, hora_cheia

SENTINELA = "0001-01-01T00:00:00"
FORMATO_IEMA = "%Y-%m-%dT%H:%M:%S"
FORMATO_OPEN_METEO = "%Y-%m-%dT%H:%M"

# Cenarios disparados sozinhos, em horas depois do inicio do relogio, sem
# sobreposicao entre eles. Com 5 s por hora, F1 a F7 aparecem em ~7 minutos:
# F1 ~20 s, F4 ~1,3 min, F3 ~2,4 min, F2 ~2,8 min, F5 ~4,7 min, F6 ~5,9 min, F7 ~6,8 min
# (cada alerta sai quando a janela da situacao fecha, alguns minutos simulados depois).
AGENDA_PADRAO = ("subida-rapida@2,estagnacao@10,estacao-offline@26,mudanca-faixa@32,"
                 "pluma@46,lacuna-critica@60,episodio-regional@80")


@dataclass
class Configuracao:
    semente: int = 42
    segundos_por_hora: float = 5.0
    dias_atras: float = 7.0
    agenda: str = AGENDA_PADRAO
    pasta_cenarios: Path = field(default_factory=lambda: Path(__file__).parent / "cenarios")

    @staticmethod
    def do_ambiente() -> "Configuracao":
        """Le SIM_SEMENTE, SIM_SEGUNDOS_POR_HORA, SIM_DIAS_ATRAS e SIM_AGENDA."""
        padrao = Configuracao()
        return Configuracao(
            semente=int(os.environ.get("SIM_SEMENTE", padrao.semente)),
            segundos_por_hora=float(os.environ.get("SIM_SEGUNDOS_POR_HORA", padrao.segundos_por_hora)),
            dias_atras=float(os.environ.get("SIM_DIAS_ATRAS", padrao.dias_atras)),
            agenda=os.environ.get("SIM_AGENDA", padrao.agenda),
        )


@dataclass(frozen=True)
class Leitura:
    estacao: Estacao
    hora: datetime
    iqar: float

    @property
    def faixa(self) -> str:
        return faixa(self.iqar)

    @property
    def valor(self) -> float:
        return round(self.iqar * CONCENTRACAO_POR_PONTO[self.estacao.poluente], 1)


class Simulador:
    def __init__(self, relogio: RelogioVirtual, gerador: Gerador,
                 cenarios: dict[str, cen.Cenario], agenda: list[cen.Agendado] | None = None,
                 semente: int = 42):
        self.relogio = relogio
        self.gerador = gerador
        self.cenarios = cenarios
        self.agenda: list[cen.Agendado] = list(agenda or [])
        self.semente = semente
        self._trava = threading.RLock()

    # ------------------------------------------------------------ construcao

    @staticmethod
    def criar(cfg: Configuracao, relogio: RelogioVirtual | None = None) -> "Simulador":
        if relogio is None:
            inicio = hora_cheia(agora_real() - timedelta(days=cfg.dias_atras))
            relogio = RelogioVirtual(inicio, cfg.segundos_por_hora)
        # A serie comeca 3 dias antes do relogio, para o /api/mapa/{id} ja ter
        # as 48 h de historico na primeira hora simulada.
        gerador = Gerador(cfg.semente, relogio.inicio - timedelta(days=3))
        disponiveis = cen.carregar(cfg.pasta_cenarios)
        sim = Simulador(relogio, gerador, disponiveis, semente=cfg.semente)
        for item in filter(None, (p.strip() for p in cfg.agenda.split(","))):
            nome, _, horas = item.partition("@")
            sim.agendar(nome, relogio.inicio + timedelta(hours=int(horas or 0)))
        return sim

    def agendar(self, nome: str, inicio: datetime | None = None) -> cen.Agendado:
        if nome not in self.cenarios:
            raise KeyError(nome)
        return self._agendar(self.cenarios[nome], inicio)

    def derrubar(self, id_estacao: int, horas: int) -> cen.Agendado:
        return self._agendar(cen.estacao_offline(id_estacao, horas), None)

    def _agendar(self, cenario: cen.Cenario, inicio: datetime | None) -> cen.Agendado:
        with self._trava:
            if inicio is None:
                inicio = self.relogio.hora_atual() + timedelta(hours=1)   # proxima hora
            agendado = cen.Agendado(cenario, inicio)
            self.agenda.append(agendado)
            return agendado

    def _ativos(self, hora: datetime):
        for ag in self.agenda:
            offset = ag.offset(hora)
            if offset is not None:
                yield ag, offset

    # ------------------------------------------------------------ dados

    def clima(self, hora: datetime) -> Clima:
        with self._trava:
            base = self.gerador.clima(hora)
            vento, direcao, chuva = base.vento, base.direcao, base.chuva
            for ag, off in self._ativos(hora):
                for seg in ag.cenario.clima:
                    if not seg.cobre(off):
                        continue
                    if "vento" in seg.dados:
                        vento = round(seg.valor("vento", off), 1)
                    if "direcao" in seg.dados:
                        direcao = int(seg.valor("direcao", off)) % 360
                    if "chuva" in seg.dados:
                        chuva = round(seg.valor("chuva", off), 1)
            return Clima(vento, direcao, chuva, base.temperatura)

    def offline(self, id_estacao: int, hora: datetime) -> bool:
        with self._trava:
            return any(seg.cobre(off)
                       for ag, off in self._ativos(hora)
                       for seg in ag.cenario.offline.get(id_estacao, []))

    def leitura(self, estacao: Estacao, hora: datetime) -> Leitura | None:
        """Leitura da estacao na hora, ou None se ela esta fora do ar."""
        with self._trava:
            hora = hora_cheia(hora)
            if self.offline(estacao.id, hora):
                return None
            clima = self.clima(hora)
            # Chuva das ultimas 8 h, com peso decrescente: o ar "limpo" pela chuva
            # volta ao normal aos poucos, e nao de uma vez (o que dispararia a F1).
            chuva_recente = sum(self.clima(hora - timedelta(hours=k)).chuva * (1 - k / 8)
                                for k in range(8))
            valor = self.gerador.iqar(estacao.id, estacao.nivel_base, hora, clima, chuva_recente)
            for ag, off in self._ativos(hora):
                for seg in ag.cenario.estacoes.get(estacao.id, []):
                    if not seg.cobre(off):
                        continue
                    if "iqar" in seg.dados:
                        # Valor do roteiro com um pouco do ruido da estacao, para
                        # o episodio nao sair "reto" demais.
                        valor = seg.valor("iqar", off) + 0.3 * self.gerador.ruido(estacao.id, hora)
                    if "delta" in seg.dados:
                        valor += seg.valor("delta", off)
            return Leitura(estacao, hora, round(max(3.0, valor), 1))

    # ------------------------------------------------------------ respostas

    def mapa(self, hora: datetime | None = None) -> list[dict]:
        """GET /api/mapa: snapshot das 14 estacoes."""
        hora = hora or self.relogio.hora_atual()
        resposta = []
        for e in ESTACOES:
            l = self.leitura(e, hora)
            resposta.append({
                "IdEstacao": e.id,
                "Descricao": e.descricao,
                "Localizacao": e.localizacao,
                "Latitude": e.latitude,
                "Longitude": e.longitude,
                "Poluente": l.estacao.poluente if l else None,
                "Valor": l.valor if l else None,
                "Iqa": l.iqar if l else 0,
                "Faixa": l.faixa if l else None,
                "DataHora": l.hora.strftime(FORMATO_IEMA) if l else SENTINELA,
            })
        return resposta

    def historico(self, id_estacao: int, hora: datetime | None = None, horas: int = 48) -> list[dict]:
        """GET /api/mapa/{id}: serie das ultimas ~48 h, uma lista por poluente.

        O poluente principal da estacao leva o IQAr; um segundo poluente vem
        abaixo dele, para o ClienteIema ter o que reduzir (fica com o maior por hora).
        Horas com a estacao fora do ar nao aparecem na serie, como na API real.
        """
        estacao = POR_ID[id_estacao]
        hora = hora_cheia(hora or self.relogio.hora_atual())
        leituras = [l for k in range(horas - 1, -1, -1)
                    if (l := self.leitura(estacao, hora - timedelta(hours=k))) is not None]
        secundario = "O3" if estacao.poluente != "O3" else "MP10"

        def serie(nome: str, fator: float) -> dict:
            iqas = [round(l.iqar * fator, 1) for l in leituras]
            return {
                "Poluente": nome,
                "DataHora": [l.hora.strftime(FORMATO_IEMA) for l in leituras],
                "ValorIqa": [f"{v:.1f}" for v in iqas],
                "FaixaIQA": [faixa(v) for v in iqas],
            }

        return [serie(estacao.poluente, 1.0), serie(secundario, 0.7)]

    def forecast(self, current: bool, hourly: bool, past_days: int = 0,
                 hora: datetime | None = None) -> dict:
        """GET /v1/forecast no formato da Open-Meteo, no mesmo relogio das medicoes.

        "hourly" vai de past_days dias atras ate a hora atual. A API real tambem
        devolve horas futuras (previsao); o simulador nao tem futuro.
        """
        hora = hora_cheia(hora or self.relogio.hora_atual())
        resposta: dict = {"timezone": "America/Sao_Paulo"}
        if current:
            c = self.clima(hora)
            resposta["current"] = {
                "time": hora.strftime(FORMATO_OPEN_METEO),
                "temperature_2m": c.temperatura,
                "precipitation": c.chuva,
                "wind_speed_10m": c.vento,
                "wind_direction_10m": c.direcao,
            }
        if hourly:
            n = max(1, past_days) * 24
            horas = [hora - timedelta(hours=k) for k in range(n, -1, -1)]
            climas = [self.clima(h) for h in horas]
            resposta["hourly"] = {
                "time": [h.strftime(FORMATO_OPEN_METEO) for h in horas],
                "temperature_2m": [c.temperatura for c in climas],
                "precipitation": [c.chuva for c in climas],
                "wind_speed_10m": [c.vento for c in climas],
                "wind_direction_10m": [c.direcao for c in climas],
            }
        return resposta

    def estado(self) -> dict:
        r = self.relogio
        atual = r.hora_atual()
        return {
            "horaVirtual": r.agora().strftime(FORMATO_IEMA),
            "horaAtual": atual.strftime(FORMATO_IEMA),
            "inicio": r.inicio.strftime(FORMATO_IEMA),
            "segundosPorHora": r.segundos_por_hora,
            "pausado": r.pausado,
            "alcancouPresente": r.alcancou_presente(),
            "semente": self.semente,
            "agenda": [{
                "cenario": ag.cenario.nome,
                "inicio": ag.inicio.strftime(FORMATO_IEMA),
                "fim": ag.fim.strftime(FORMATO_IEMA),
                "situacao": ("ativo" if ag.offset(atual) is not None
                             else "encerrado" if atual >= ag.fim else "agendado"),
            } for ag in self.agenda],
            "estacoesOffline": [e.id for e in ESTACOES if self.offline(e.id, atual)],
        }
