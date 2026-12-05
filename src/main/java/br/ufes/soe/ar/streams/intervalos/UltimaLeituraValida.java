package br.ufes.soe.ar.streams.intervalos;

import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * Estado da deteccao de periodos OFFLINE de uma estacao.
 *
 * <p>Estacao fora do ar quase nao gera evento: a leitura com campos nulos entra no
 * Kafka uma unica vez (a chave de dedup {@code id@null} se repete), e uma estacao
 * atrasada simplesmente nao publica nada. Nao da para filtrar um evento que nao
 * existe. Por isso o periodo offline e deduzido pelo BURACO entre duas leituras
 * validas: quando a estacao volta, o intervalo entre a ultima leitura antes da
 * queda e a primeira depois dela vira um {@link IntervaloEstacao} OFFLINE.
 *
 * @param idEstacao   estacao
 * @param localizacao bairro
 * @param municipio   municipio
 * @param ultima      carimbo da ultima leitura valida
 * @param buraco      periodo offline detectado nesta atualizacao, ou nulo
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record UltimaLeituraValida(
        int idEstacao,
        String localizacao,
        String municipio,
        LocalDateTime ultima,
        Intervalo buraco
) {

    public static UltimaLeituraValida vazia() {
        return new UltimaLeituraValida(0, null, null, null, null);
    }

    /** Agregador: considera mais uma leitura valida. */
    public UltimaLeituraValida registrar(Medicao m, RegraIntervalos regra) {
        LocalDateTime t = m.dataHoraMedicao();
        if (ultima != null && !t.isAfter(ultima)) {
            if (Duration.between(t, ultima).toHours() >= regra.saltoReplayHoras()) {
                // O replay recomecou no passado: a serie da estacao recomeca.
                return new UltimaLeituraValida(m.idEstacao(), m.localizacao(), m.municipio(), t, null);
            }
            // Repetida ou fora de ordem: nada muda, nenhum buraco novo.
            return new UltimaLeituraValida(idEstacao, localizacao, municipio, ultima, null);
        }

        Intervalo novoBuraco = null;
        if (ultima != null
                && Duration.between(ultima, t).compareTo(Duration.ofHours(regra.limiteOffline(m.idEstacao()))) > 0) {
            // Leituras as 10h e as 14h: sem dados nas horas 11, 12 e 13 -> [11h, 14h).
            novoBuraco = new Intervalo(ultima.plus(Intervalo.HORA), t);
        }
        return new UltimaLeituraValida(m.idEstacao(), m.localizacao(), m.municipio(), t, novoBuraco);
    }

    public IntervaloEstacao comoIntervalo() {
        return new IntervaloEstacao(IntervaloEstacao.Tipo.OFFLINE, idEstacao, localizacao,
                municipio, buraco, null, null, 0);
    }
}
