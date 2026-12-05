package br.ufes.soe.ar.streams.estagnacao;

import br.ufes.soe.ar.Amostras;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.EventoEstagnacao;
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
import java.time.LocalDateTime;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * F4 em Kafka Streams, testada sem cluster. Os limiares sao os da proposta:
 * IQAr acima de 40 por 6 horas consecutivas, vento medio abaixo de 8 km/h e
 * nenhuma chuva.
 */
class EstagnacaoStreamsTest {

    private static final RegraEstagnacao REGRA = new RegraEstagnacao(6, 40.0, 8.0, 0.0, 2);
    private static final LocalDateTime INICIO = LocalDateTime.of(2026, 9, 20, 0, 0);

    @TempDir
    Path estado;

    private TopologyTestDriver driver;
    private TestInputTopic<String, Medicao> medicoes;
    private TestInputTopic<String, CondicaoClima> clima;
    private TestOutputTopic<String, EventoEstagnacao> derivados;

    @BeforeEach
    void montar() {
        Properties props = Streams.configuracao("teste-f4");
        props.put(StreamsConfig.STATE_DIR_CONFIG, estado.toString());
        driver = new TopologyTestDriver(EstagnacaoStreams.topologia(REGRA), props);

        medicoes = driver.createInputTopic(Topicos.MEDICOES,
                Serdes.String().serializer(), JsonSerde.de(Medicao.class).serializer());
        clima = driver.createInputTopic(Topicos.CLIMA,
                Serdes.String().serializer(), JsonSerde.de(CondicaoClima.class).serializer());
        derivados = driver.createOutputTopic(Topicos.DERIVADOS,
                Serdes.String().deserializer(), JsonSerde.de(EventoEstagnacao.class).deserializer());
    }

    @AfterEach
    void fechar() {
        driver.close();
    }

    /** Clima e medicao da hora, nessa ordem, como o produtor-replay publica. */
    private void hora(int h, double iqar, double vento, double chuva) {
        clima.pipeInput("grande-vitoria", Amostras.clima(INICIO.plusHours(h), vento, chuva));
        medicoes.pipeInput("4", Amostras.medicao(4, INICIO.plusHours(h), iqar));
    }

    private void medicao(int h, double iqar) {
        medicoes.pipeInput("4", Amostras.medicao(4, INICIO.plusHours(h), iqar));
    }

    @Test
    void seisHorasAcimaComVentoFracoESemChuvaGeramUmEvento() {
        for (int h = 0; h < 8; h++) {
            hora(h, 45 + h, 5.0, 0.0);
        }

        List<EventoEstagnacao> eventos = derivados.readValuesToList();
        assertEquals(1, eventos.size(), "um evento por episodio, mesmo com 8 horas acima");

        EventoEstagnacao e = eventos.get(0);
        assertEquals(4, e.idEstacao());
        assertEquals(INICIO, e.janelaInicio());
        assertEquals(INICIO.plusHours(5), e.janelaFim());
        assertEquals(6, e.horasAcimaDoLimite());
        assertEquals(45.0, e.iqarMinimo());
        assertEquals(50.0, e.iqarMaximo());
        assertEquals(5.0, e.ventoMedio(), 1e-9);
        assertEquals(0.0, e.chuvaAcumulada());
        assertEquals("NE", e.ventoDirecaoPredominante());
    }

    @Test
    void ventoForteDispersaENaoHaEpisodio() {
        for (int h = 0; h < 8; h++) {
            hora(h, 55, 15.0, 0.0);
        }
        assertTrue(derivados.isEmpty());
    }

    @Test
    void chuvaRemoveOParticuladoENaoHaEpisodio() {
        for (int h = 0; h < 6; h++) {
            hora(h, 55, 5.0, h == 3 ? 0.4 : 0.0);
        }
        assertTrue(derivados.isEmpty());
    }

    @Test
    void horaNoLimiteEncerraOEpisodioEPermiteUmNovo() {
        for (int h = 0; h < 6; h++) {
            hora(h, 50, 5.0, 0.0);
        }
        hora(6, 40, 5.0, 0.0);          // no limite: nao conta como acima
        for (int h = 7; h < 13; h++) {
            hora(h, 50, 5.0, 0.0);
        }

        List<EventoEstagnacao> eventos = derivados.readValuesToList();
        assertEquals(2, eventos.size());
        assertEquals(INICIO.plusHours(7), eventos.get(1).janelaInicio());
    }

    @Test
    void horaFaltandoQuebraAsHorasConsecutivas() {
        for (int h : new int[] {0, 1, 2, 4, 5, 6, 7, 8}) {     // 3h sem leitura
            hora(h, 50, 5.0, 0.0);
        }
        assertTrue(derivados.isEmpty(), "de 4h a 8h sao so 5 horas consecutivas");

        hora(9, 50, 5.0, 0.0);
        EventoEstagnacao e = derivados.readValue();
        assertEquals(INICIO.plusHours(4), e.janelaInicio());
    }

    @Test
    void leituraRepetidaNaoContaDuasVezes() {
        for (int h = 0; h < 5; h++) {
            hora(h, 50, 5.0, 0.0);
            medicao(h, 50);             // republicada pelo produtor
        }
        assertTrue(derivados.isEmpty(), "5 horas distintas, mesmo com 10 leituras");

        hora(5, 50, 5.0, 0.0);
        assertEquals(1, derivados.readValuesToList().size());
    }

    @Test
    void horaSemClimaUsaAUltimaCondicaoConhecidaDentroDaValidade() {
        // Clima so nas horas pares. As impares usam o clima da hora anterior.
        for (int h = 0; h < 6; h++) {
            if (h % 2 == 0) {
                hora(h, 50, 5.0, 0.0);
            } else {
                medicao(h, 50);
            }
        }
        assertEquals(1, derivados.readValuesToList().size());
    }

    @Test
    void semClimaNaoAfirmaOEpisodio() {
        for (int h = 0; h < 8; h++) {
            medicao(h, 55);
        }
        assertTrue(derivados.isEmpty());
    }

    @Test
    void climaVelhoDemaisNaoValeParaAHora() {
        hora(0, 50, 5.0, 0.0);          // ultimo clima conhecido: 0h
        for (int h = 1; h < 8; h++) {
            medicao(h, 50);             // de 3h em diante o clima de 0h ja venceu
        }
        assertTrue(derivados.isEmpty());
    }

    @Test
    void replayRecomecandoNoPassadoReiniciaAEstacao() {
        for (int h = 20; h < 26; h++) {
            hora(h, 50, 5.0, 0.0);
        }
        assertEquals(1, derivados.readValuesToList().size());

        // O replay volta 20 horas e reproduz o mesmo tipo de episodio.
        for (int h = 0; h < 6; h++) {
            hora(h, 50, 5.0, 0.0);
        }
        assertEquals(1, derivados.readValuesToList().size());
    }

    @Test
    void estacaoOfflineEIgnorada() {
        for (int h = 0; h < 3; h++) {
            hora(h, 50, 5.0, 0.0);
        }
        medicoes.pipeInput("4", Amostras.offline(4));
        for (int h = 3; h < 6; h++) {
            hora(h, 50, 5.0, 0.0);
        }
        assertEquals(1, derivados.readValuesToList().size());
    }
}
