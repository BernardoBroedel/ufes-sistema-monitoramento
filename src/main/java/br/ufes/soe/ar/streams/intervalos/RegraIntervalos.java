package br.ufes.soe.ar.streams.intervalos;

import br.ufes.soe.ar.infra.Config;
import br.ufes.soe.ar.infra.Estacoes;

import java.time.Duration;
import java.util.Map;
import java.util.TreeMap;

/**
 * Parametros da montagem de intervalos (episodios e periodos offline), lidos de
 * {@code config.properties}.
 *
 * @param iqarMinimo        leituras acima disto formam episodio
 * @param gap               maior intervalo entre leituras de um mesmo episodio
 * @param grace             tolerancia a leituras atrasadas nas janelas
 * @param offlineHoras      buraco maior que isto vira intervalo OFFLINE
 * @param offlinePorEstacao excecoes ao limite de offline, por estacao
 * @param saltoReplayHoras  recuo no tempo a partir do qual o replay recomecou
 */
public record RegraIntervalos(
        double iqarMinimo,
        Duration gap,
        Duration grace,
        int offlineHoras,
        Map<Integer, Integer> offlinePorEstacao,
        int saltoReplayHoras
) {

    public static RegraIntervalos deConfig() {
        int padrao = Config.inteiro("offline.horas");
        Map<Integer, Integer> excecoes = new TreeMap<>();
        for (int id : Estacoes.GRANDE_VITORIA) {
            int limite = Config.inteiro("offline.horas.estacao." + id, padrao);
            if (limite != padrao) {
                excecoes.put(id, limite);
            }
        }
        return new RegraIntervalos(
                Config.decimal("episodio.iqar.minimo"),
                Duration.ofMinutes(Config.inteiro("episodio.gap.minutos")),
                Duration.ofMinutes(Config.inteiro("janelas.grace.minutos")),
                padrao,
                excecoes,
                Config.inteiro("f3.salto.replay.horas"));
    }

    /** Limite de buraco (em horas) para a estacao contar como offline. */
    public int limiteOffline(int idEstacao) {
        return offlinePorEstacao.getOrDefault(idEstacao, offlineHoras);
    }
}
