package br.ufes.soe.ar.streams.regional;

import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.Map;
import java.util.TreeMap;

/**
 * Variante KTable da F7: as estacoes em Moderada ou pior AGORA.
 *
 * <p>Mesmo padrao do {@code UserLocations} do Lab2, em que pessoas entram e saem
 * de cidades: aqui estacoes ENTRAM e SAEM da faixa Moderada. A agregacao e sobre
 * uma KGroupedTable, entao precisa de dois lados:
 * <ul>
 *   <li><b>adder</b> ({@link #entra}): recebe o valor NOVO da estacao; ela entra
 *       no conjunto se estiver em Moderada ou pior;</li>
 *   <li><b>subtractor</b> ({@link #sai}): recebe o valor ANTIGO; a estacao sai do
 *       conjunto. Sem ele, uma estacao que voltou para Boa ficaria no conjunto
 *       para sempre.</li>
 * </ul>
 * Quando a leitura de uma estacao muda, o Streams chama primeiro o subtractor com
 * a leitura antiga e depois o adder com a nova.
 *
 * @param estacoes estacoes em episodio, por id
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record EstacoesEmEpisodio(Map<Integer, LeituraResumo> estacoes) {

    public EstacoesEmEpisodio {
        estacoes = estacoes == null ? Map.of() : Map.copyOf(estacoes);
    }

    public static EstacoesEmEpisodio vazio() {
        return new EstacoesEmEpisodio(Map.of());
    }

    /** Adder. */
    public EstacoesEmEpisodio entra(Medicao nova) {
        LeituraResumo l = LeituraResumo.de(nova);
        if (!l.emEpisodio()) {
            return this;
        }
        Map<Integer, LeituraResumo> m = new TreeMap<>(estacoes);
        m.put(nova.idEstacao(), l);
        return new EstacoesEmEpisodio(m);
    }

    /** Subtractor. */
    public EstacoesEmEpisodio sai(Medicao antiga) {
        if (!estacoes.containsKey(antiga.idEstacao())) {
            return this;
        }
        Map<Integer, LeituraResumo> m = new TreeMap<>(estacoes);
        m.remove(antiga.idEstacao());
        return new EstacoesEmEpisodio(m);
    }
}
