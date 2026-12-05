package br.ufes.soe.ar.modelo;

import br.ufes.soe.ar.allen.Intervalo;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Um intervalo da linha do tempo de uma estacao, publicado em {@code ar.intervalos}
 * (chave = idEstacao). E a materia-prima da algebra de Allen nas situacoes F5 e F6,
 * e da linha do tempo do painel.
 *
 * @param tipo        EPISODIO (IQAr acima do limite) ou OFFLINE (estacao sem dados)
 * @param idEstacao   estacao a que o intervalo pertence
 * @param localizacao bairro da estacao
 * @param municipio   municipio da estacao
 * @param intervalo   periodo, semiaberto {@code [inicio, fim)}
 * @param pico        maior IQAr do episodio (nulo para OFFLINE)
 * @param poluente    poluente critico no pico (nulo para OFFLINE)
 * @param leituras    quantas leituras horarias formaram o episodio (0 para OFFLINE)
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record IntervaloEstacao(
        Tipo tipo,
        int idEstacao,
        String localizacao,
        String municipio,
        Intervalo intervalo,
        Double pico,
        String poluente,
        int leituras
) {

    public enum Tipo {
        EPISODIO, OFFLINE
    }

    @JsonIgnore
    public boolean ehEpisodio() {
        return tipo == Tipo.EPISODIO;
    }

    @JsonIgnore
    public String descricaoCurta() {
        return tipo == Tipo.EPISODIO
                ? "%s episodio %s, pico %.1f (%s)".formatted(localizacao, intervalo, pico, poluente)
                : "%s offline %s".formatted(localizacao, intervalo);
    }
}
