package br.ufes.soe.ar.streams.pluma;

import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.infra.Estacoes;
import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.infra.Vizinhanca;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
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
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlumaStreamsTest {

    static final RegraPluma REGRA = new RegraPluma(Duration.ofHours(3), 45, Duration.ofHours(1));
    static final LocalDateTime T0 = LocalDateTime.of(2026, 9, 20, 0, 0);
    static final int NE = 45;
    static final int SW = 225;

    @TempDir
    Path estado;

    TopologyTestDriver driver;
    TestInputTopic<String, IntervaloEstacao> intervalos;
    TestInputTopic<String, CondicaoClima> clima;
    TestOutputTopic<String, Alerta> alertas;

    @BeforeEach
    void montar() {
        Properties props = Streams.configuracao("teste-f5");
        props.put(StreamsConfig.STATE_DIR_CONFIG, estado.toString());
        driver = new TopologyTestDriver(PlumaStreams.topologia(REGRA), props);

        TestInputTopic<String, EstacaoVizinhanca> vizinhanca = driver.createInputTopic(Topicos.VIZINHANCA,
                Serdes.String().serializer(), JsonSerde.de(EstacaoVizinhanca.class).serializer());
        Vizinhanca.todas().forEach(e -> vizinhanca.pipeInput(String.valueOf(e.idEstacao()), e));

        intervalos = driver.createInputTopic(Topicos.INTERVALOS,
                Serdes.String().serializer(), JsonSerde.de(IntervaloEstacao.class).serializer());
        clima = driver.createInputTopic(Topicos.CLIMA_POR_HORA,
                Serdes.String().serializer(), JsonSerde.de(CondicaoClima.class).serializer());
        alertas = driver.createOutputTopic(Topicos.ALERTAS,
                Serdes.String().deserializer(), JsonSerde.de(Alerta.class).deserializer());
    }

    @AfterEach
    void fechar() {
        driver.close();
    }

    void ventoODiaTodo(int direcao) {
        for (int h = 0; h < 24; h++) {
            CondicaoClima c = new CondicaoClima(T0.plusHours(h), 24, 0, 12, direcao, Instant.now());
            clima.pipeInput(TempoDoEvento.chaveHora(c.dataHora()), c);
        }
    }

    /** Episodio [inicio, fim) da estacao, publicado quando a sessao fecha (no fim). */
    void episodio(int estacao, int inicio, int fim, double pico) {
        IntervaloEstacao i = new IntervaloEstacao(IntervaloEstacao.Tipo.EPISODIO, estacao,
                Estacoes.localizacao(estacao), Estacoes.municipio(estacao),
                new Intervalo(T0.plusHours(inicio), T0.plusHours(fim)), pico, "MP10", fim - inicio);
        intervalos.pipeInput(String.valueOf(estacao), i,
                TempoDoEvento.epochMillis(T0.plusHours(fim)));
    }

    @Test
    void episodioQueSeSobrepoeAoDaVizinhaComVentoAFavorEhPluma() {
        ventoODiaTodo(NE);
        episodio(3, 10, 15, 72);     // Jardim Camburi
        episodio(4, 12, 17, 58);     // Enseada do Sua, 2 h depois

        List<Alerta> saida = alertas.readValuesToList();
        assertEquals(1, saida.size(), "o par sai nas duas ordens no self-join, mas so uma precede");
        Alerta a = saida.get(0);
        assertEquals(Alerta.Tipo.F5_PLUMA, a.tipo());
        assertEquals(4, a.idEstacao(), "o alerta e da estacao de destino");
        assertEquals(58.0, a.iqar());
        assertEquals(Alerta.Severidade.MEDIA, a.severidade());
        assertTrue(a.mensagem().contains("Pluma de Jardim Camburi chegando a Enseada do Su"), a.mensagem());
        assertTrue(a.mensagem().contains("OVERLAPS"), a.mensagem());
        assertTrue(a.mensagem().contains("defasagem de 2h"), a.mensagem());
        assertEquals(List.of(3, 4), a.estacoesRelacionadas(), "origem e destino, para o mapa");
        assertEquals("OVERLAPS", a.relacaoAllen());
    }

    @Test
    void ventoContrarioNaoConfirmaAPluma() {
        ventoODiaTodo(SW);           // sopra de Enseada para Jardim Camburi
        episodio(3, 10, 15, 72);
        episodio(4, 12, 17, 58);
        assertTrue(alertas.isEmpty());
    }

    @Test
    void comVentoContrarioAPlumaEhNoOutroSentido() {
        ventoODiaTodo(SW);
        episodio(4, 10, 15, 72);     // agora a Enseada piora primeiro
        episodio(3, 12, 17, 58);
        Alerta a = alertas.readValue();
        assertEquals(3, a.idEstacao());
        assertTrue(alertas.isEmpty());
    }

    @Test
    void episodiosQueEncostamTambemSaoPluma() {
        ventoODiaTodo(NE);
        episodio(3, 10, 14, 60);
        episodio(4, 14, 18, 55);
        assertTrue(alertas.readValue().mensagem().contains("MEETS"));
    }

    @Test
    void beforeSoContaComFolgaDeAte3Horas() {
        ventoODiaTodo(NE);
        episodio(3, 2, 5, 60);
        episodio(4, 7, 10, 55);      // folga de 2 h
        assertTrue(alertas.readValue().mensagem().contains("BEFORE"));

        episodio(4, 13, 15, 52);     // 3 h depois do 7-10, mas 8 h depois do de Jardim Camburi
        assertTrue(alertas.isEmpty());
    }

    @Test
    void piorasSimultaneasNaoSaoPluma() {
        ventoODiaTodo(NE);
        episodio(3, 10, 15, 60);
        episodio(4, 10, 17, 55);     // STARTS: comecaram juntas
        assertTrue(alertas.isEmpty());
    }

    @Test
    void estacoesQueNaoSaoVizinhasNaoSaoComparadas() {
        ventoODiaTodo(NE);
        episodio(3, 10, 15, 60);     // Jardim Camburi
        episodio(5, 12, 17, 55);     // Vitoria-Centro: nao e vizinha direta
        assertTrue(alertas.isEmpty());
    }

    @Test
    void severidadeAltaQuandoODestinoChegaARuim() {
        ventoODiaTodo(NE);
        episodio(3, 10, 15, 95);
        episodio(4, 12, 17, 88);
        assertEquals(Alerta.Severidade.ALTA, alertas.readValue().severidade());
    }

    @Test
    void intervalosOfflineNaoEntramNaF5() {
        ventoODiaTodo(NE);
        intervalos.pipeInput("3", new IntervaloEstacao(IntervaloEstacao.Tipo.OFFLINE, 3, "Jardim Camburi",
                "Vitoria", new Intervalo(T0.plusHours(10), T0.plusHours(15)), null, null, 0),
                TempoDoEvento.epochMillis(T0.plusHours(15)));
        episodio(4, 12, 17, 58);
        assertTrue(alertas.isEmpty());
    }
}
