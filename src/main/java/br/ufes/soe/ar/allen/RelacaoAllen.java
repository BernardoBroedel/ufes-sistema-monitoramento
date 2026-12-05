package br.ufes.soe.ar.allen;

/**
 * As 13 relacoes da algebra de intervalos de Allen (J. F. Allen, "Maintaining
 * Knowledge about Temporal Intervals", 1983).
 *
 * <p>Sao EXAUSTIVAS e MUTUAMENTE EXCLUSIVAS: entre dois intervalos quaisquer vale
 * sempre uma, e so uma, delas. Seis relacoes basicas, suas seis inversas, e EQUALS,
 * que e a propria inversa.
 *
 * <p>Os nomes das constantes seguem o artigo original, que e como aparecem na
 * literatura de CEP. Cada uma traz tambem o simbolo classico e uma descricao em
 * portugues, usados nos alertas e no painel.
 *
 * <pre>
 *   relacao        A em relacao a B          condicao
 *   BEFORE         AAA    BBB                A.fim &lt; B.inicio
 *   MEETS          AAABBB                    A.fim = B.inicio
 *   OVERLAPS       AAAA                      A.inicio &lt; B.inicio &lt; A.fim &lt; B.fim
 *                    BBBB
 *   STARTS         AA                        A.inicio = B.inicio, A.fim &lt; B.fim
 *                  BBBBB
 *   DURING           AA                      B.inicio &lt; A.inicio, A.fim &lt; B.fim
 *                  BBBBBB
 *   FINISHES          AA                     B.inicio &lt; A.inicio, A.fim = B.fim
 *                  BBBBB
 *   EQUALS         AAAA                      A.inicio = B.inicio, A.fim = B.fim
 *                  BBBB
 * </pre>
 */
public enum RelacaoAllen {

    BEFORE("<", "antes de"),
    MEETS("m", "encosta em"),
    OVERLAPS("o", "se sobrepoe a"),
    STARTS("s", "comeca junto e termina antes de"),
    DURING("d", "esta contido em"),
    FINISHES("f", "comeca depois e termina junto com"),
    EQUALS("=", "coincide com"),
    FINISHED_BY("fi", "comeca antes e termina junto com"),
    CONTAINS("di", "contem"),
    STARTED_BY("si", "comeca junto e termina depois de"),
    OVERLAPPED_BY("oi", "e sobreposto por"),
    MET_BY("mi", "e encostado por"),
    AFTER(">", "depois de");

    private final String simbolo;
    private final String descricao;

    RelacaoAllen(String simbolo, String descricao) {
        this.simbolo = simbolo;
        this.descricao = descricao;
    }

    /** Simbolo da notacao de Allen ({@code <, m, o, s, d, f, =} e inversas). */
    public String simbolo() {
        return simbolo;
    }

    /** Leitura em portugues: "A {descricao} B". */
    public String descricao() {
        return descricao;
    }

    /** Relacao de B em relacao a A, quando esta e a de A em relacao a B. */
    public RelacaoAllen inversa() {
        return switch (this) {
            case BEFORE -> AFTER;
            case MEETS -> MET_BY;
            case OVERLAPS -> OVERLAPPED_BY;
            case STARTS -> STARTED_BY;
            case DURING -> CONTAINS;
            case FINISHES -> FINISHED_BY;
            case EQUALS -> EQUALS;
            case FINISHED_BY -> FINISHES;
            case CONTAINS -> DURING;
            case STARTED_BY -> STARTS;
            case OVERLAPPED_BY -> OVERLAPS;
            case MET_BY -> MEETS;
            case AFTER -> BEFORE;
        };
    }

    /**
     * true quando os intervalos tem algum instante em comum. As quatro relacoes
     * "de fora" (BEFORE, MEETS e inversas) sao as unicas sem intersecao. E o
     * criterio da F6: so ha lacuna de monitoramento se o periodo offline cruza o
     * episodio.
     */
    public boolean seCruzam() {
        return switch (this) {
            case BEFORE, MEETS, MET_BY, AFTER -> false;
            default -> true;
        };
    }

    /**
     * true quando A comeca estritamente antes de B e termina antes de B terminar:
     * BEFORE, MEETS e OVERLAPS. Sao as unicas relacoes com sentido de deslocamento
     * de A para B, e por isso as que a F5 aceita como propagacao de pluma.
     */
    public boolean precede() {
        return this == BEFORE || this == MEETS || this == OVERLAPS;
    }

    /** Ex.: "A se sobrepoe a B (o)". */
    public String frase(String a, String b) {
        return "%s %s %s (%s)".formatted(a, descricao, b, simbolo);
    }
}
