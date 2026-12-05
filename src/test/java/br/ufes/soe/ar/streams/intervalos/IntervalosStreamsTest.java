package br.ufes.soe.ar.streams.intervalos;

import br.ufes.soe.ar.Amostras;
import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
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
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IntervalosStreamsTest {

    static final RegraIntervalos REGRA = new RegraIntervalos(40.0, Duration.ofMinutes(90),
            Duration.ofMinutes(60), 2, Map.of(9, 9), 12);
    static final LocalDateTime T0 = LocalDateTime.of(2026, 9, 20, 0, 0);

    @TempDir
    Path estado;

    TopologyTestDriver driver;
    TestInputTopic<String, Medicao> medicoes;
    TestOutputTopic<String, IntervaloEstacao> intervalos;

    @BeforeEach
    void montar() {
        Properties props = Streams.configuracao("teste-intervalos");
        props.put(StreamsConfig.STATE_DIR_CONFIG, estado.toString());
        driver = new TopologyTestDriver(IntervalosStreams.topologia(REGRA), props);
        medicoes = driver.createInputTopic(Topicos.MEDICOES,
                Serdes.String().serializer(), JsonSerde.de(Medicao.class).serializer());
        intervalos = driver.createOutputTopic(Topicos.INTERVALOS,
                Serdes.String().deserializer(), JsonSerde.de(IntervaloEstacao.class).deserializer());
    }

    @AfterEach
    void fechar() {
        driver.close();
    }

    void leitura(int estacao, int hora, double iqar) {
        medicoes.pipeInput(String.valueOf(estacao), Amostras.medicao(estacao, T0.plusHours(hora), iqar));
    }

    static Intervalo h(int inicio, int fim) {
        return new Intervalo(T0.plusHours(inicio), T0.plusHours(fim));
    }

    @Test
    void horasSeguidasAcimaDoLimiteViramUmEpisodioQuandoASessaoFecha() {
        for (int h = 0; h < 12; h++) {
            leitura(4, h, h >= 2 && h <= 5 ? 50 + h : 30);
        }
        List<IntervaloEstacao> saida = intervalos.readValuesToList();
        assertEquals(1, saida.size());
        IntervaloEstacao e = saida.get(0);
        assertEquals(IntervaloEstacao.Tipo.EPISODIO, e.tipo());
        assertEquals(4, e.idEstacao());
        assertEquals(h(2, 6), e.intervalo(), "leituras das 2h as 5h: [2h, 6h)");
        assertEquals(55.0, e.pico());
        assertEquals(4, e.leituras());
    }

    @Test
    void oEpisodioFechaMesmoComTodasAsOutrasLeiturasNormais() {
        // O ponto do desenho: so leituras abaixo do limite depois do episodio,
        // de outra estacao inclusive. Com um filter antes da sessao, nada sairia.
        leitura(3, 0, 60);
        leitura(3, 1, 62);
        for (int h = 2; h < 6; h++) {
            leitura(5, h, 20);
        }
        assertEquals(List.of(h(0, 2)), intervalos.readValuesToList().stream()
                .map(IntervaloEstacao::intervalo).toList());
    }

    @Test
    void umaHoraNormalNoMeioSeparaDoisEpisodios() {
        int[] iqar = {50, 52, 30, 55, 56, 20, 20, 20, 20, 20};
        for (int h = 0; h < iqar.length; h++) {
            leitura(4, h, iqar[h]);
        }
        assertEquals(List.of(h(0, 2), h(3, 5)), intervalos.readValuesToList().stream()
                .map(IntervaloEstacao::intervalo).toList());
    }

    @Test
    void episodioAindaAbertoNaoSai() {
        for (int h = 0; h < 4; h++) {
            leitura(4, h, 60);
        }
        assertTrue(intervalos.isEmpty(), "a sessao so sai depois de gap + grace sem leitura alta");
    }

    @Test
    void buracoMaiorQueOLimiteViraIntervaloOffline() {
        leitura(8, 10, 20);
        leitura(8, 14, 20);          // sem dados as 11h, 12h e 13h
        List<IntervaloEstacao> saida = intervalos.readValuesToList();
        assertEquals(1, saida.size());
        assertEquals(IntervaloEstacao.Tipo.OFFLINE, saida.get(0).tipo());
        assertEquals(h(11, 14), saida.get(0).intervalo());
    }

    @Test
    void buracoDentroDoLimiteNaoEhOffline() {
        leitura(8, 10, 20);
        leitura(8, 12, 20);          // so as 11h faltou: 2 h entre leituras, nao passa de 2 h
        assertTrue(intervalos.isEmpty());
    }

    @Test
    void cidadeContinentalTemLimiteProprio() {
        leitura(9, 0, 20);
        leitura(9, 8, 20);           // 8 h de atraso: normal para a estacao 9
        assertTrue(intervalos.isEmpty());
        leitura(9, 18, 20);          // 10 h: agora sim
        assertEquals(h(9, 18), intervalos.readValue().intervalo());
    }

    @Test
    void estacaoOfflineNaoVaiParaOsIntervalosNemQuebraOBuraco() {
        leitura(8, 10, 20);
        medicoes.pipeInput("8", Amostras.offline(8));
        leitura(8, 14, 20);
        assertEquals(h(11, 14), intervalos.readValue().intervalo());
    }
}
