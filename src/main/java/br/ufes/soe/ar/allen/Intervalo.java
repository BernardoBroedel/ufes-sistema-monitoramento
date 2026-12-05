package br.ufes.soe.ar.allen;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * Intervalo de tempo SEMIABERTO {@code [inicio, fim)}: inclui o inicio e exclui o
 * fim. E a unidade sobre a qual a algebra de Allen raciocina.
 *
 * <p><b>Por que semiaberto.</b> As leituras do IEMA sao horarias: a leitura das 13h
 * representa a hora inteira, das 13h as 14h. Um episodio com leituras das 10h as
 * 13h ocupa, portanto, {@code [10h, 14h)}. Com essa convencao:
 * <ul>
 *   <li>dois episodios em horas seguidas ({@code [10h, 14h)} e {@code [14h, 16h)})
 *       se ENCOSTAM (MEETS) exatamente, sem buraco nem sobreposicao;</li>
 *   <li>um episodio de uma unica leitura ainda tem duracao (1 h), e Allen exige
 *       intervalos com inicio estritamente antes do fim.</li>
 * </ul>
 * Com instantes fechados ({@code [10h, 13h]}), MEETS quase nunca aconteceria e uma
 * leitura isolada seria um ponto, que nao e intervalo.
 *
 * @param inicio primeiro instante do intervalo (incluido)
 * @param fim    primeiro instante depois do intervalo (excluido)
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record Intervalo(LocalDateTime inicio, LocalDateTime fim) {

    /** Duracao de uma leitura do IEMA. */
    public static final Duration HORA = Duration.ofHours(1);

    public Intervalo {
        Objects.requireNonNull(inicio, "inicio");
        Objects.requireNonNull(fim, "fim");
        if (!inicio.isBefore(fim)) {
            throw new IllegalArgumentException(
                    "intervalo precisa ter inicio antes do fim: [" + inicio + ", " + fim + ")");
        }
    }

    /**
     * Intervalo coberto por leituras horarias da primeira ate a ultima, inclusive:
     * {@code [primeira, ultima + 1h)}.
     */
    public static Intervalo dasLeituras(LocalDateTime primeira, LocalDateTime ultima) {
        return new Intervalo(primeira, ultima.plus(HORA));
    }

    public Duration duracao() {
        return Duration.between(inicio, fim);
    }

    /** true se o instante esta dentro do intervalo (inicio incluido, fim excluido). */
    public boolean contem(LocalDateTime instante) {
        return !instante.isBefore(inicio) && instante.isBefore(fim);
    }

    /**
     * Tempo entre o fim deste intervalo e o inicio do outro, quando o outro vem
     * depois; zero se eles se encostam ou se cruzam. Na F5 e a "folga" de um
     * BEFORE: quanto tempo a pluma levou de uma estacao a outra.
     */
    public Duration folgaAte(Intervalo depois) {
        Duration d = Duration.between(fim, depois.inicio);
        return d.isNegative() ? Duration.ZERO : d;
    }

    @Override
    public String toString() {
        return "[" + inicio + ", " + fim + ")";
    }
}
