package br.ufes.soe.ar.streams.intervalos;

import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.LocalDateTime;

/**
 * Valor agregado de uma sessao de episodio (session window): o que se sabe do
 * episodio enquanto ele esta aberto. O inicio e o fim vem da propria janela de
 * sessao, que vai da primeira a ultima leitura.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record EpisodioParcial(
        int idEstacao,
        String localizacao,
        String municipio,
        double pico,
        String poluente,
        int leituras
) {

    /** Inicializador do {@code aggregate}. */
    public static EpisodioParcial vazio() {
        return new EpisodioParcial(0, null, null, 0, null, 0);
    }

    /** Agregador: mais uma leitura acima do limite. */
    public EpisodioParcial adicionar(Medicao m) {
        boolean novoPico = m.iqar() > pico;
        return new EpisodioParcial(m.idEstacao(), m.localizacao(), m.municipio(),
                novoPico ? m.iqar() : pico,
                novoPico ? m.poluenteCritico() : poluente,
                leituras + 1);
    }

    /**
     * Merger das session windows: quando uma leitura atrasada preenche o buraco
     * entre duas sessoes, o Streams junta as duas numa so.
     */
    public EpisodioParcial juntar(EpisodioParcial outro) {
        EpisodioParcial maior = outro.pico > pico ? outro : this;
        EpisodioParcial comNome = localizacao != null ? this : outro;
        return new EpisodioParcial(comNome.idEstacao, comNome.localizacao, comNome.municipio,
                maior.pico, maior.poluente, leituras + outro.leituras);
    }

    /** Intervalo fechado, das leituras da primeira a ultima: {@code [primeira, ultima + 1h)}. */
    public IntervaloEstacao comoIntervalo(LocalDateTime primeira, LocalDateTime ultima) {
        return new IntervaloEstacao(IntervaloEstacao.Tipo.EPISODIO, idEstacao, localizacao,
                municipio, Intervalo.dasLeituras(primeira, ultima), pico, poluente, leituras);
    }
}
