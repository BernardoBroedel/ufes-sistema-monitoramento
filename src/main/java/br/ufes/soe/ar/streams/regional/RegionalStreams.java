package br.ufes.soe.ar.streams.regional;

import br.ufes.soe.ar.infra.Config;
import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.Medicao;
import br.ufes.soe.ar.serde.JsonSerde;
import br.ufes.soe.ar.streams.Streams;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;

/**
 * F7 - EPISODIO REGIONAL SIMULTANEO (janela temporal, sem Allen).
 *
 * <p>Quando UMA estacao piora, a causa provavelmente e local. Quando varias pioram
 * na mesma hora, o problema e da regiao: calmaria, inversao termica ou uma fonte
 * grande cujo efeito se espalha. A F7 detecta essa simultaneidade; e o
 * complemento da F5, que descarta justamente as pioras simultaneas.
 *
 * <pre>
 *  ar.medicoes ─filter(operacional)─┬─► groupBy(chave = grande-vitoria)          repartition
 *                                   │     ─► windowedBy(tumbling 1 h, grace 1 h)
 *                                   │     ─► aggregate(PanoramaRegional)          todas as estacoes da hora
 *                                   │     ─► suppress(ate a janela fechar)        um resultado por hora
 *                                   │     ─► toStream ─► map(chave = hora) ─► filter(regra regional)
 *                                   │     ─► leftJoin(GlobalKTable clima.por-hora) ─► mapValues(Alerta)
 *                                   │     ─► peek ─► to(ar.alertas)
 *                                   │
 *                                   └─► toTable(leitura atual por estacao)       KStream -&gt; KTable
 *                                         ─► groupBy(chave = grande-vitoria)     KGroupedTable
 *                                         ─► aggregate(adder: entra, subtractor: sai)
 *                                         ─► toStream ─► to(ar.regiao-agora)      painel e mapa
 * </pre>
 *
 * <p><b>Por que tumbling.</b> As leituras do IEMA sao de hora cheia: cada janela
 * {@code [14h, 15h)} tem exatamente uma leitura por estacao e responde "nesta hora,
 * quantas estavam ruins?".
 *
 * <p><b>Por que suppress.</b> Sem ele a janela emitiria uma atualizacao a cada
 * leitura (1 estacao, 2, 3...) e o alerta sairia com a contagem ainda crescendo.
 * Com ele sai um resultado por hora, ja fechado, uma hora (o grace) depois.
 *
 * <p><b>As duas saidas.</b> A janela responde "na hora X, quantas estavam ruins?"
 * (historico, alerta). A KTable com subtractor responde "AGORA, quantas estao
 * ruins?" (estado vivo, para o painel), no padrao do {@code UserLocations} do Lab2.
 *
 * <p>Uso: {@code java -cp target/monitoramento-ar.jar br.ufes.soe.ar.streams.regional.RegionalStreams}
 * (o clima do alerta vem de {@code clima.por-hora}, publicado pela F4).
 */
public final class RegionalStreams {

    public static final String APPLICATION_ID = "f7-regional";
    public static final String REGIAO = "grande-vitoria";
    public static final String STORE_PANORAMA = "f7-panorama-por-hora";
    public static final String STORE_ATUAL = "f7-leitura-atual";
    public static final String STORE_AGORA = "f7-em-episodio-agora";

    private RegionalStreams() {
    }

    public static void main(String[] args) {
        int minimo = Config.inteiro("f7.minimo.estacoes");
        Duration grace = Duration.ofMinutes(Config.inteiro("janelas.grace.minutos"));
        System.out.printf("%s | F7: na mesma hora, >= %d estacoes em Moderada ou pior E >= metade das operando%n",
                APPLICATION_ID, minimo);
        System.out.printf("  %s -> %s e %s%n%n", Topicos.MEDICOES, Topicos.ALERTAS, Topicos.REGIAO_AGORA);
        Streams.executar(topologia(minimo, grace), Streams.configuracao(APPLICATION_ID));
    }

    public static Topology topologia(int minimo, Duration grace) {
        Serde<String> texto = Serdes.String();
        Serde<Medicao> medicaoSerde = JsonSerde.de(Medicao.class);
        Serde<CondicaoClima> climaSerde = JsonSerde.de(CondicaoClima.class);
        Serde<PanoramaRegional> panoramaSerde = JsonSerde.de(PanoramaRegional.class);
        Serde<EstacoesEmEpisodio> agoraSerde = JsonSerde.de(EstacoesEmEpisodio.class);

        StreamsBuilder builder = new StreamsBuilder();
        GlobalKTable<String, CondicaoClima> clima = builder.globalTable(Topicos.CLIMA_POR_HORA,
                Consumed.with(texto, climaSerde),
                Materialized.<String, CondicaoClima, KeyValueStore<Bytes, byte[]>>as("f7-clima-por-hora")
                        .withKeySerde(texto)
                        .withValueSerde(climaSerde));

        KStream<String, Medicao> medicoes = builder
                .stream(Topicos.MEDICOES, Consumed.with(texto, medicaoSerde))
                .filter((estacao, m) -> m != null && m.operacional(), Named.as("f7-operacional"));

        // ---------------------------------------------------------- alerta por hora
        medicoes
                .groupBy((estacao, m) -> REGIAO, Grouped.with("f7-medicao-por-regiao", texto, medicaoSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofHours(1), grace))
                .aggregate(PanoramaRegional::vazio,
                        (regiao, m, p) -> p.registrar(m),
                        Named.as("f7-panorama"),
                        Materialized.<String, PanoramaRegional, WindowStore<Bytes, byte[]>>as(STORE_PANORAMA)
                                .withKeySerde(texto)
                                .withValueSerde(panoramaSerde))
                .suppress(Suppressed.<Windowed<String>>untilWindowCloses(Suppressed.BufferConfig.unbounded())
                        .withName("f7-hora-fechada"))
                .toStream(Named.as("f7-horas"))
                .map((janela, p) -> {
                    var inicio = TempoDoEvento.deEpochMillis(janela.window().start());
                    return KeyValue.pair(TempoDoEvento.chaveHora(inicio), p.naHora(inicio));
                }, Named.as("f7-chave-hora"))
                .filter((hora, p) -> p != null && p.ehRegional(minimo), Named.as("f7-regra-regional"))
                .leftJoin(clima, (hora, p) -> hora, PanoramaRegional::alerta, Named.as("f7-clima-da-hora"))
                .selectKey((hora, a) -> a.tipo().name(), Named.as("f7-chave-tipo"))
                .peek((tipo, a) -> System.out.printf("  !! %s [%s] %s%n", a.tipo(), a.severidade(), a.mensagem()),
                        Named.as("f7-log"))
                .to(Topicos.ALERTAS, Produced.with(texto, JsonSerde.de(Alerta.class)));

        // ---------------------------------------------------------- estado "agora"
        medicoes
                .toTable(Named.as("f7-leitura-atual"),
                        Materialized.<String, Medicao, KeyValueStore<Bytes, byte[]>>as(STORE_ATUAL)
                                .withKeySerde(texto)
                                .withValueSerde(medicaoSerde))
                .groupBy((estacao, m) -> KeyValue.pair(REGIAO, m),
                        Grouped.with("f7-leitura-por-regiao", texto, medicaoSerde))
                .aggregate(EstacoesEmEpisodio::vazio,
                        (regiao, nova, agora) -> agora.entra(nova),
                        (regiao, antiga, agora) -> agora.sai(antiga),
                        Named.as("f7-agora"),
                        Materialized.<String, EstacoesEmEpisodio, KeyValueStore<Bytes, byte[]>>as(STORE_AGORA)
                                .withKeySerde(texto)
                                .withValueSerde(agoraSerde))
                .toStream(Named.as("f7-agora-stream"))
                .to(Topicos.REGIAO_AGORA, Produced.with(texto, agoraSerde));

        return builder.build();
    }
}
