package br.ufes.soe.ar.allen;

import br.ufes.soe.ar.serde.Json;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static br.ufes.soe.ar.allen.RelacaoAllen.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AllenTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 11, 22, 0, 0);

    /** Intervalo [h1, h2) em horas a partir de T0. */
    private static Intervalo h(int inicio, int fim) {
        return new Intervalo(T0.plusHours(inicio), T0.plusHours(fim));
    }

    // ------------------------------------------------------ uma por relacao

    @ParameterizedTest(name = "[{0},{1}) {4} [{2},{3})")
    @CsvSource({
            // A          B          relacao
            "0, 2,      3, 5,      BEFORE",
            "0, 3,      3, 5,      MEETS",
            "0, 4,      2, 6,      OVERLAPS",
            "0, 2,      0, 5,      STARTS",
            "2, 4,      0, 6,      DURING",
            "3, 5,      0, 5,      FINISHES",
            "1, 4,      1, 4,      EQUALS",
            "0, 5,      3, 5,      FINISHED_BY",
            "0, 6,      2, 4,      CONTAINS",
            "0, 5,      0, 2,      STARTED_BY",
            "2, 6,      0, 4,      OVERLAPPED_BY",
            "3, 5,      0, 3,      MET_BY",
            "3, 5,      0, 2,      AFTER",
    })
    void classificaCadaUmaDasTrezeRelacoes(int ai, int af, int bi, int bf, RelacaoAllen esperada) {
        assertEquals(esperada, Allen.relacao(h(ai, af), h(bi, bf)));
    }

    // ------------------------------------------------------ propriedades, exaustivas

    /** Todos os intervalos com extremos inteiros em [0, 5]: 15 intervalos, 225 pares. */
    private static List<Intervalo> grade() {
        List<Intervalo> todos = new ArrayList<>();
        for (int i = 0; i <= 5; i++) {
            for (int f = i + 1; f <= 5; f++) {
                todos.add(h(i, f));
            }
        }
        return todos;
    }

    @Test
    void asTrezeRelacoesAparecemNaGrade() {
        Set<RelacaoAllen> vistas = EnumSet.noneOf(RelacaoAllen.class);
        for (Intervalo a : grade()) {
            for (Intervalo b : grade()) {
                vistas.add(Allen.relacao(a, b));
            }
        }
        assertEquals(EnumSet.allOf(RelacaoAllen.class), vistas, "as 13 sao alcancaveis");
    }

    @Test
    void relacaoDeBComAEhSempreAInversaDaDeAComB() {
        for (Intervalo a : grade()) {
            for (Intervalo b : grade()) {
                assertEquals(Allen.relacao(a, b).inversa(), Allen.relacao(b, a), a + " x " + b);
            }
        }
    }

    @Test
    void inversaDaInversaEhAPropriaRelacao() {
        for (RelacaoAllen r : RelacaoAllen.values()) {
            assertEquals(r, r.inversa().inversa());
        }
        assertEquals(EQUALS, EQUALS.inversa());
    }

    @Test
    void umIntervaloEhIgualASiMesmo() {
        for (Intervalo a : grade()) {
            assertEquals(EQUALS, Allen.relacao(a, a));
        }
    }

    @Test
    void seCruzamBateComAIntersecaoReal() {
        for (Intervalo a : grade()) {
            for (Intervalo b : grade()) {
                boolean intersecao = a.inicio().isBefore(b.fim()) && b.inicio().isBefore(a.fim());
                assertEquals(intersecao, Allen.relacao(a, b).seCruzam(), a + " x " + b);
            }
        }
    }

    @Test
    void precedeSoParaBeforeMeetsEOverlaps() {
        assertEquals(EnumSet.of(BEFORE, MEETS, OVERLAPS),
                EnumSet.copyOf(List.of(RelacaoAllen.values()).stream().filter(RelacaoAllen::precede).toList()));
    }

    // ------------------------------------------------------ intervalo

    @Test
    void intervaloPrecisaTerInicioAntesDoFim() {
        assertThrows(IllegalArgumentException.class, () -> h(3, 3));
        assertThrows(IllegalArgumentException.class, () -> h(4, 2));
    }

    @Test
    void leiturasHorariasViramIntervaloSemiaberto() {
        Intervalo episodio = Intervalo.dasLeituras(T0.plusHours(10), T0.plusHours(13));
        assertEquals(h(10, 14), episodio);
        assertEquals(Duration.ofHours(4), episodio.duracao());
        assertTrue(episodio.contem(T0.plusHours(13)));
        assertFalse(episodio.contem(T0.plusHours(14)), "o fim nao pertence ao intervalo");

        Intervalo leituraUnica = Intervalo.dasLeituras(T0, T0);
        assertEquals(Duration.ofHours(1), leituraUnica.duracao(), "uma leitura vale a hora inteira");
    }

    @Test
    void folgaEhOTempoEntreUmIntervaloEOProximo() {
        assertEquals(Duration.ofHours(2), h(0, 3).folgaAte(h(5, 8)));
        assertEquals(Duration.ZERO, h(0, 3).folgaAte(h(3, 8)), "encostados");
        assertEquals(Duration.ZERO, h(0, 4).folgaAte(h(2, 8)), "sobrepostos");
    }

    @Test
    void intervaloVaiEVoltaEmJson() throws Exception {
        Intervalo i = h(10, 14);
        String json = Json.mapper().writeValueAsString(i);
        assertEquals("{\"inicio\":\"2026-11-22T10:00:00\",\"fim\":\"2026-11-22T14:00:00\"}", json);
        assertEquals(i, Json.mapper().readValue(json, Intervalo.class));
    }

    // ------------------------------------------------------ os casos do dominio

    @Test
    void episodiosEmHorasSeguidasSeEncostam() {
        // Leituras das 10h as 13h e das 14h as 15h: horas seguidas, sem buraco.
        Intervalo primeiro = Intervalo.dasLeituras(T0.plusHours(10), T0.plusHours(13));
        Intervalo segundo = Intervalo.dasLeituras(T0.plusHours(14), T0.plusHours(15));
        assertEquals(MEETS, Allen.relacao(primeiro, segundo));
    }

    @Test
    void plumaEmTransitoEntreVizinhas() {
        // F5: Jardim Camburi [10h, 15h), Enseada do Sua [12h, 17h).
        RelacaoAllen r = Allen.relacao(h(10, 15), h(12, 17));
        assertEquals(OVERLAPS, r);
        assertTrue(r.precede(), "A comeca antes: ha sentido de deslocamento");
        assertEquals("Jardim Camburi se sobrepoe a Enseada do Sua (o)",
                r.frase("Jardim Camburi", "Enseada do Sua"));
    }

    @Test
    void piorasSimultaneasNaoSaoPluma() {
        // Mesmo inicio: as duas pioraram juntas, caso de episodio regional (F7).
        assertFalse(Allen.relacao(h(10, 15), h(10, 17)).precede());
        assertFalse(Allen.relacao(h(10, 15), h(10, 15)).precede());
    }

    @Test
    void estacaoMudaDuranteTodoOEpisodioDaVizinha() {
        // F6: Jardim Camburi offline [12h, 20h), episodio em Vitoria-Centro [13h, 17h).
        RelacaoAllen r = Allen.relacao(h(12, 20), h(13, 17));
        assertEquals(CONTAINS, r);
        assertTrue(r.seCruzam());
    }

    @Test
    void estacaoQueVoltaAntesDoEpisodioNaoEhLacuna() {
        // F6: offline [8h, 12h), episodio [12h, 16h): se encostam, mas nao se cruzam.
        assertFalse(Allen.relacao(h(8, 12), h(12, 16)).seCruzam());
    }
}
