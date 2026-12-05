package br.ufes.soe.ar.infra;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RegistroDeduplicacaoTest {

    @TempDir
    Path pasta;

    @Test
    void podaDescartaAsLeiturasMaisAntigasENaoUmaEstacaoInteira() {
        LocalDateTime base = LocalDateTime.of(2026, 11, 22, 0, 0);
        Set<String> chaves = new LinkedHashSet<>();
        for (int h = 0; h < 3; h++) {
            for (int estacao : new int[] {1, 4, 9}) {
                chaves.add(estacao + "@" + base.plusHours(h));
            }
        }

        List<String> mantidas = RegistroDeduplicacao.recentes(chaves, 3);

        // As tres mantidas sao as da hora mais recente, uma de cada estacao. Com a
        // ordem textual antiga, sobrariam so leituras da estacao 9.
        assertEquals(List.of(
                "1@" + base.plusHours(2),
                "4@" + base.plusHours(2),
                "9@" + base.plusHours(2)), mantidas);
    }

    @Test
    void registroSobreviveAoReinicio() throws Exception {
        Path arquivo = pasta.resolve("dedup");
        RegistroDeduplicacao primeiro = new RegistroDeduplicacao(arquivo.toString());
        assertTrue(primeiro.registrarSeNova("4@2026-11-22T14:00"));
        assertFalse(primeiro.registrarSeNova("4@2026-11-22T14:00"));
        primeiro.salvar();
        assertTrue(Files.exists(arquivo));

        RegistroDeduplicacao depois = new RegistroDeduplicacao(arquivo.toString());
        assertFalse(depois.registrarSeNova("4@2026-11-22T14:00"), "ja publicada antes do reinicio");
        assertTrue(depois.registrarSeNova("4@2026-11-22T15:00"));
    }
}
