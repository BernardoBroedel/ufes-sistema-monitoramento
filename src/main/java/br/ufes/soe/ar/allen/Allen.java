package br.ufes.soe.ar.allen;

import java.time.LocalDateTime;

/**
 * Classifica a relacao de Allen entre dois intervalos.
 *
 * <p>So compara os quatro extremos ({@code A.inicio}, {@code A.fim},
 * {@code B.inicio}, {@code B.fim}), sem nenhuma aritmetica de tempo. Primeiro
 * resolve os casos sem intersecao (BEFORE, MEETS e inversas); nos que sobram os
 * intervalos se cruzam, e a combinacao "inicio antes/igual/depois" com "fim
 * antes/igual/depois" decide entre as nove relacoes restantes:
 *
 * <pre>
 *                     A.fim &lt; B.fim   A.fim = B.fim   A.fim &gt; B.fim
 *   A.inicio &lt; B.inicio  OVERLAPS      FINISHED_BY     CONTAINS
 *   A.inicio = B.inicio  STARTS        EQUALS          STARTED_BY
 *   A.inicio &gt; B.inicio  DURING        FINISHES        OVERLAPPED_BY
 * </pre>
 */
public final class Allen {

    private Allen() {
    }

    /** Relacao de {@code a} em relacao a {@code b}. */
    public static RelacaoAllen relacao(Intervalo a, Intervalo b) {
        if (a.fim().isBefore(b.inicio())) {
            return RelacaoAllen.BEFORE;
        }
        if (a.fim().isEqual(b.inicio())) {
            return RelacaoAllen.MEETS;
        }
        if (b.fim().isBefore(a.inicio())) {
            return RelacaoAllen.AFTER;
        }
        if (b.fim().isEqual(a.inicio())) {
            return RelacaoAllen.MET_BY;
        }

        int inicio = comparar(a.inicio(), b.inicio());
        int fim = comparar(a.fim(), b.fim());
        if (inicio < 0) {
            return fim < 0 ? RelacaoAllen.OVERLAPS
                    : fim == 0 ? RelacaoAllen.FINISHED_BY
                    : RelacaoAllen.CONTAINS;
        }
        if (inicio == 0) {
            return fim < 0 ? RelacaoAllen.STARTS
                    : fim == 0 ? RelacaoAllen.EQUALS
                    : RelacaoAllen.STARTED_BY;
        }
        return fim < 0 ? RelacaoAllen.DURING
                : fim == 0 ? RelacaoAllen.FINISHES
                : RelacaoAllen.OVERLAPPED_BY;
    }

    private static int comparar(LocalDateTime x, LocalDateTime y) {
        return Integer.signum(x.compareTo(y));
    }
}
