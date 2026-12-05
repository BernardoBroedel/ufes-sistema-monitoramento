package br.ufes.soe.ar.streams.regional;

import br.ufes.soe.ar.infra.Estacoes;
import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.Medicao;
import br.ufes.soe.ar.serde.JsonSerde;
import br.ufes.soe.ar.streams.Streams;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RegionalStreamsTest {

    static final LocalDateTime T0 = LocalDateTime.of(2026, 9, 20, 0, 0);
    static final int[] GV = {1, 2, 3, 4, 5, 6, 8, 9};

    @TempDir
    Path estado;

    TopologyTestDriver driver;
    TestInputTopic<String, Medicao> medicoes;
    TestInputTopic<String, CondicaoClima> clima;
    TestOutputTopic<String, Alerta> alertas;
    TestOutputTopic<String, EstacoesEmEpisodio> agora;

    @BeforeEach
    void montar() {
        Properties props = Streams.configuracao("teste-f7");
        props.put(StreamsConfig.STATE_DIR_CONFIG, estado.toString());
        driver = new TopologyTestDriver(RegionalStreams.topologia(3, Duration.ofHours(1)), props);
        medicoes = driver.createInputTopic(Topicos.MEDICOES,
                Serdes.String().serializer(), JsonSerde.de(Medicao.class).serializer());
        clima = driver.createInputTopic(Topicos.CLIMA_POR_HORA,
                Serdes.String().serializer(), JsonSerde.de(CondicaoClima.class).serializer());
        alertas = driver.createOutputTopic(Topicos.ALERTAS,
                Serdes.String().deserializer(), JsonSerde.de(Alerta.class).deserializer());
        agora = driver.createOutputTopic(Topicos.REGIAO_AGORA,
                Serdes.String().deserializer(), JsonSerde.de(EstacoesEmEpisodio.class).deserializer());
    }

    @AfterEach
    void fechar() {
        driver.close();
    }

    void leitura(int estacao, int hora, double iqar) {
        medicoes.pipeInput(String.valueOf(estacao), new Medicao(estacao, "RGV" + estacao,
                Estacoes.localizacao(estacao), Estacoes.municipio(estacao), 0, 0, "MP10", 30.0, iqar,
                iqar > 40 ? "Moderada" : "Boa", T0.plusHours(hora), Instant.now()));
    }

    /** Uma hora inteira: as estacoes de {@code ruins} com o IQAr dado, as outras em Boa. */
    void hora(int h, Map<Integer, Double> ruins, int... offline) {
        for (int e : GV) {
            if (java.util.Arrays.stream(offline).noneMatch(x -> x == e)) {
                leitura(e, h, ruins.getOrDefault(e, 25.0));
            }
        }
    }

    /** Horas calmas depois, so para o tempo andar e as janelas fecharem (grace de 1 h). */
    void horasCalmas(int de, int ate) {
        for (int h = de; h < ate; h++) {
            hora(h, Map.of());
        }
    }

    @Test
    void quatroDeOitoEstacoesRuinsNaMesmaHoraEhEpisodioRegional() {
        CondicaoClima c = new CondicaoClima(T0.plusHours(14), 24, 0, 4.0, 45, Instant.now());
        clima.pipeInput(TempoDoEvento.chaveHora(c.dataHora()), c);
        hora(14, Map.of(2, 44.0, 3, 61.0, 4, 83.0, 5, 47.0));
        horasCalmas(15, 18);

        List<Alerta> saida = alertas.readValuesToList();
        assertEquals(1, saida.size());
        Alerta a = saida.get(0);
        assertEquals(Alerta.Tipo.F7_EPISODIO_REGIONAL, a.tipo());
        assertEquals(4, a.idEstacao(), "a pior estacao");
        assertEquals(83.0, a.iqar());
        assertEquals(Alerta.Severidade.ALTA, a.severidade(), "a Enseada esta em Ruim");
        assertTrue(a.mensagem().contains("4 de 8 estacoes"), a.mensagem());
        assertTrue(a.mensagem().contains("Serra, Vit"), a.mensagem());
        assertTrue(a.mensagem().contains("vento NE 4,0 km/h, sem chuva"), a.mensagem());
        assertEquals(List.of(2, 3, 4, 5), a.estacoesRelacionadas());
    }

    @Test
    void tresDeOitoNaoBastaPorqueNaoEhMetade() {
        hora(14, Map.of(3, 61.0, 4, 63.0, 5, 47.0));
        horasCalmas(15, 18);
        assertTrue(alertas.isEmpty());
    }

    @Test
    void estacoesOfflineNaoEscondemOEpisodio() {
        // As mesmas 3 ruins, mas 3 estacoes fora do ar: 3 de 5 operando, mais da metade.
        hora(14, Map.of(3, 61.0, 4, 63.0, 5, 47.0), 6, 8, 9);
        horasCalmas(15, 18);
        Alerta a = alertas.readValue();
        assertEquals(Alerta.Severidade.MEDIA, a.severidade());
        assertTrue(a.mensagem().contains("3 de 5 estacoes"), a.mensagem());
    }

    @Test
    void duasEstacoesNuncaBastamMesmoSendoMaioria() {
        hora(14, Map.of(3, 61.0, 4, 63.0), 1, 2, 5, 6, 8);    // 2 de 3 operando
        horasCalmas(15, 18);
        assertTrue(alertas.isEmpty());
    }

    @Test
    void umAlertaPorHoraEsoDepoisDaJanelaFechar() {
        hora(14, Map.of(2, 44.0, 3, 61.0, 4, 63.0, 5, 47.0));
        hora(15, Map.of(2, 45.0, 3, 62.0, 4, 64.0, 5, 48.0));
        assertTrue(alertas.isEmpty(), "com grace de 1 h, a janela das 14h ainda nao fechou");
        horasCalmas(16, 19);
        assertEquals(2, alertas.readValuesToList().size());
    }

    @Test
    void leituraRepetidaNaMesmaHoraNaoContaDuasVezes() {
        hora(14, Map.of(3, 61.0, 4, 63.0, 5, 47.0));
        leitura(3, 14, 61.0);        // reenvio: com count seriam 4 "estacoes"
        horasCalmas(15, 18);
        assertTrue(alertas.isEmpty());
    }

    @Test
    void cincoEstacoesSaoAltaMesmoEmModerada() {
        hora(14, Map.of(1, 45.0, 2, 44.0, 3, 61.0, 4, 63.0, 5, 47.0));
        horasCalmas(15, 18);
        assertEquals(Alerta.Severidade.ALTA, alertas.readValue().severidade());
    }

    @Test
    void ktableComSubtractorMostraQuemEstaRuimAgora() {
        leitura(3, 10, 61.0);
        leitura(4, 10, 63.0);
        leitura(3, 11, 30.0);        // Jardim Camburi voltou para Boa: sai do conjunto

        EstacoesEmEpisodio ultimo = null;
        for (var kv : agora.readKeyValuesToList()) {
            assertEquals(RegionalStreams.REGIAO, kv.key);
            ultimo = kv.value;
        }
        assertEquals(java.util.Set.of(4), ultimo.estacoes().keySet());
    }
}
