package br.ufes.soe.ar.streams.lacuna;

import br.ufes.soe.ar.Amostras;
import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.allen.RelacaoAllen;
import br.ufes.soe.ar.infra.Estacoes;
import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.infra.Vizinhanca;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.modelo.Medicao;
import br.ufes.soe.ar.serde.JsonSerde;
import br.ufes.soe.ar.streams.Streams;
import br.ufes.soe.ar.streams.intervalos.RegraIntervalos;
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

class LacunaStreamsTest {

    static final RegraIntervalos REGRA = new RegraIntervalos(40.0, Duration.ofMinutes(90),
            Duration.ofHours(1), 2, Map.of(9, 9), 12);
    static final LocalDateTime T0 = LocalDateTime.of(2026, 9, 20, 0, 0);

    @TempDir
    Path estado;

    TopologyTestDriver driver;
    TestInputTopic<String, IntervaloEstacao> intervalos;
    TestInputTopic<String, Medicao> medicoes;
    TestOutputTopic<String, Alerta> alertas;

    @BeforeEach
    void montar() {
        Properties props = Streams.configuracao("teste-f6");
        props.put(StreamsConfig.STATE_DIR_CONFIG, estado.toString());
        driver = new TopologyTestDriver(LacunaStreams.topologia(REGRA), props);

        TestInputTopic<String, EstacaoVizinhanca> vizinhanca = driver.createInputTopic(Topicos.VIZINHANCA,
                Serdes.String().serializer(), JsonSerde.de(EstacaoVizinhanca.class).serializer());
        Vizinhanca.todas().forEach(e -> vizinhanca.pipeInput(String.valueOf(e.idEstacao()), e));

        intervalos = driver.createInputTopic(Topicos.INTERVALOS,
                Serdes.String().serializer(), JsonSerde.de(IntervaloEstacao.class).serializer());
        medicoes = driver.createInputTopic(Topicos.MEDICOES,
                Serdes.String().serializer(), JsonSerde.de(Medicao.class).serializer());
        alertas = driver.createOutputTopic(Topicos.ALERTAS,
                Serdes.String().deserializer(), JsonSerde.de(Alerta.class).deserializer());
    }

    @AfterEach
    void fechar() {
        driver.close();
    }

    void intervalo(IntervaloEstacao.Tipo tipo, int estacao, int inicio, int fim) {
        IntervaloEstacao i = new IntervaloEstacao(tipo, estacao, Estacoes.localizacao(estacao),
                Estacoes.municipio(estacao), new Intervalo(T0.plusHours(inicio), T0.plusHours(fim)),
                tipo == IntervaloEstacao.Tipo.EPISODIO ? 74.0 : null,
                tipo == IntervaloEstacao.Tipo.EPISODIO ? "MP10" : null,
                tipo == IntervaloEstacao.Tipo.EPISODIO ? fim - inicio : 0);
        intervalos.pipeInput(String.valueOf(estacao), i, TempoDoEvento.epochMillis(T0.plusHours(fim)));
    }

    void episodio(int estacao, int inicio, int fim) {
        intervalo(IntervaloEstacao.Tipo.EPISODIO, estacao, inicio, fim);
    }

    void offline(int estacao, int inicio, int fim) {
        intervalo(IntervaloEstacao.Tipo.OFFLINE, estacao, inicio, fim);
    }

    void leitura(int estacao, int hora) {
        medicoes.pipeInput(String.valueOf(estacao), Amostras.medicao(estacao, T0.plusHours(hora), 20));
    }

    // ------------------------------------------------------ retroativo

    @Test
    void offlineQueContemOEpisodioDaVizinhaEhLacunaAlta() {
        episodio(4, 13, 17);         // Enseada do Sua
        offline(3, 12, 20);          // Jardim Camburi, vizinha, muda o episodio inteiro

        Alerta a = alertas.readValue();
        assertEquals(Alerta.Tipo.F6_LACUNA_MONITORAMENTO, a.tipo());
        assertEquals(3, a.idEstacao(), "o alerta e da estacao muda");
        assertEquals(Alerta.Severidade.ALTA, a.severidade());
        assertEquals(74.0, a.iqar(), "o IQAr e o do episodio que ela nao viu");
        assertTrue(a.mensagem().contains("CONTAINS"), a.mensagem());
        assertTrue(a.mensagem().contains("retorno da estacao"), a.mensagem());
        assertEquals(List.of(3, 4), a.estacoesRelacionadas(), "estacao muda e estacao do episodio");
        assertEquals("CONTAINS", a.relacaoAllen());
        assertTrue(alertas.isEmpty());
    }

    @Test
    void offlineQueCobreSoParteDoEpisodioEhLacunaMedia() {
        episodio(4, 13, 17);
        offline(3, 15, 20);          // caiu no meio do episodio
        Alerta a = alertas.readValue();
        assertEquals(Alerta.Severidade.MEDIA, a.severidade());
        assertTrue(a.mensagem().contains("OVERLAPPED_BY"), a.mensagem());
    }

    @Test
    void offlineQueTerminaAntesDoEpisodioNaoEhLacuna() {
        episodio(4, 12, 16);
        offline(3, 8, 12);           // MEETS: voltou exatamente quando o episodio comecou
        assertTrue(alertas.isEmpty());
    }

    @Test
    void estacoesQueNaoSaoVizinhasNaoGeramLacuna() {
        episodio(5, 13, 17);         // Vitoria-Centro
        offline(3, 12, 20);          // Jardim Camburi nao e vizinha direta
        assertTrue(alertas.isEmpty());
    }

    @Test
    void offlineEEpisodioDaMesmaEstacaoNaoSaoLacunaDeVizinha() {
        episodio(4, 13, 17);
        offline(4, 17, 20);
        assertTrue(alertas.isEmpty());
    }

    // ------------------------------------------------------ ao vivo

    @Test
    void vizinhaAindaMudaQuandoOEpisodioFechaGeraAlertaNaHora() {
        leitura(3, 11);              // ultima leitura de Jardim Camburi
        episodio(4, 13, 17);         // fecha com Jardim Camburi ainda sem dados

        Alerta a = alertas.readValue();
        assertEquals(3, a.idEstacao());
        assertEquals(Alerta.Severidade.ALTA, a.severidade());
        assertTrue(a.mensagem().startsWith("Lacuna critica: "), a.mensagem());
        assertTrue(a.mensagem().contains("CONTAINS"), a.mensagem());
        assertTrue(alertas.isEmpty(), "Carapina (2), a outra vizinha de JC, nao e vizinha da Enseada");
    }

    @Test
    void quandoAEstacaoVoltaORetroativoConfirmaALacuna() {
        leitura(3, 11);
        episodio(4, 13, 17);
        leitura(3, 20);
        offline(3, 12, 20);
        List<Alerta> saida = alertas.readValuesToList();
        assertEquals(2, saida.size());
        assertTrue(saida.get(0).mensagem().startsWith("Lacuna critica: "));
        assertTrue(saida.get(1).mensagem().contains("confirmada no retorno"));
    }

    @Test
    void vizinhaQueCaiuNoMeioDoEpisodioEhLacunaMedia() {
        leitura(3, 14);
        episodio(4, 13, 18);         // JC sem dados de 15h em diante: offline [15h, 19h)
        Alerta a = alertas.readValue();
        assertEquals(Alerta.Severidade.MEDIA, a.severidade());
        assertTrue(a.mensagem().contains(RelacaoAllen.OVERLAPPED_BY.name()), a.mensagem());
    }

    @Test
    void vizinhaComLeituraRecenteNaoEstaMuda() {
        leitura(3, 16);
        episodio(4, 13, 17);
        assertTrue(alertas.isEmpty());
    }

    @Test
    void cidadeContinentalTemLimiteProprio() {
        leitura(9, 10);              // 7 h sem dados no fim do episodio: normal para a estacao 9
        episodio(1, 12, 17);         // Laranjeiras, vizinha da Cidade Continental
        assertTrue(alertas.isEmpty());
    }
}
