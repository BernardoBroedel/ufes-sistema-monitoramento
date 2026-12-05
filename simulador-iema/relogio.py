"""Relogio virtual acelerado.

Uma hora simulada passa em poucos segundos reais. O relogio comeca no passado
recente e corre ate alcancar o presente; dali em diante acompanha o relogio real.

Por que no passado: o produtor Java descarta timestamps mais de 5 min no futuro
(TempoDoEvento.paraRegistro), e a retencao do Kafka e medida pelo timestamp do
registro. Comecando dias atras, todo evento tem horario valido e dentro da
retencao de 7 dias.

Os horarios sao do fuso de Sao Paulo, sem informacao de fuso (como a API do IEMA
devolve). O Brasil nao tem horario de verao desde 2019, entao o deslocamento fixo
de -3 h basta e dispensa o pacote tzdata no Windows.
"""

import time
from datetime import datetime, timedelta, timezone
from typing import Callable

FUSO = timezone(timedelta(hours=-3))


def agora_real() -> datetime:
    return datetime.now(FUSO).replace(tzinfo=None)


def hora_cheia(t: datetime) -> datetime:
    return t.replace(minute=0, second=0, microsecond=0)


class RelogioVirtual:
    def __init__(
        self,
        inicio: datetime,
        segundos_por_hora: float,
        relogio_real: Callable[[], datetime] = agora_real,
        monotonico: Callable[[], float] = time.monotonic,
    ):
        if segundos_por_hora <= 0:
            raise ValueError("segundos_por_hora precisa ser positivo")
        self._relogio_real = relogio_real
        self._monotonico = monotonico
        self.inicio = inicio
        self.segundos_por_hora = float(segundos_por_hora)
        self.pausado = False
        self._ancora_virtual = inicio
        self._ancora_real = monotonico()

    def _sem_teto(self) -> datetime:
        if self.pausado:
            return self._ancora_virtual
        decorrido = self._monotonico() - self._ancora_real
        return self._ancora_virtual + timedelta(hours=decorrido / self.segundos_por_hora)

    def agora(self) -> datetime:
        """Instante virtual. Nunca passa do relogio real."""
        return min(self._sem_teto(), self._relogio_real())

    def hora_atual(self) -> datetime:
        """Hora cheia corrente: e a DataHora das leituras publicadas agora."""
        return hora_cheia(self.agora())

    def alcancou_presente(self) -> bool:
        return self._sem_teto() >= self._relogio_real()

    def _reancorar(self) -> None:
        self._ancora_virtual = self.agora()
        self._ancora_real = self._monotonico()

    def ajustar_velocidade(self, segundos_por_hora: float) -> None:
        if segundos_por_hora <= 0:
            raise ValueError("segundos_por_hora precisa ser positivo")
        self._reancorar()
        self.segundos_por_hora = float(segundos_por_hora)

    def pausar(self) -> None:
        if not self.pausado:
            self._reancorar()
            self.pausado = True

    def retomar(self) -> None:
        if self.pausado:
            self._ancora_real = self._monotonico()
            self.pausado = False
