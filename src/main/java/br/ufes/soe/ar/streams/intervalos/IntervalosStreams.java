package br.ufes.soe.ar.streams.intervalos;

import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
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
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.SessionWindows;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.SessionStore;

/**
 * Linha do tempo das estacoes: transforma leituras (pontos) em INTERVALOS, que e
 * o que a algebra de Allen compara. Publica em {@code ar.intervalos}, lido pelas
 * topologias F5 (pluma) e F6 (lacuna).
 *
 * <pre>
 *  ar.medicoes ─filter(operacional)─┬─► selectKey(id|episodio ou id|normal) ─► repartition(1 particao)
 *                                   │     ─► groupByKey ─► SessionWindows(gap 90 min, grace 1 h)
 *                                   │     ─► aggregate(EpisodioParcial) ─► suppress(ate a sessao fechar)
 *                                   │     ─► toStream ─► filter(so id|episodio) ─► map(IntervaloEstacao EPISODIO)
 *                                   │                                                   │
 *                                   └─► groupByKey ─► aggregate(UltimaLeituraValida)    │ merge
 *                                         ─► toStream ─► filter(buraco) ─► mapValues(OFFLINE)
 *                                                                                       ▼
 *                                                                          peek ─► to(ar.intervalos)
 * </pre>
 *
 * <p><b>Episodios: por que nao um simples filter antes da sessao.</b> O
 * {@code suppress} so enxerga o tempo passar pelos registros que CHEGAM a ele. Se
 * as leituras abaixo do limite fossem filtradas antes, o episodio de uma estacao
 * so fecharia quando aparecesse outra leitura acima do limite; num dia tranquilo,
 * nunca. Por isso nenhuma leitura e descartada: cada uma recebe a chave
 * {@code id|episodio} ou {@code id|normal}. As sessoes de {@code id|episodio} so
 * contem horas acima do limite (uma hora normal no meio abre buraco de 2 h, maior
 * que o gap), e as leituras normais continuam passando pelo mesmo processador,
 * fazendo o tempo andar. Tudo vai para UMA particao (sao 8 estacoes) para que
 * qualquer leitura avance o relogio de todas.
 *
 * <p><b>Offline: o buraco entre leituras.</b> Ver {@link UltimaLeituraValida}.
 *
 * <p>Uso: {@code java -cp target/monitoramento-ar.jar br.ufes.soe.ar.streams.intervalos.IntervalosStreams}
 */
public final class IntervalosStreams {

    public static final String APPLICATION_ID = "intervalos";
    public static final String STORE_EPISODIOS = "intervalos-episodios";
    public static final String STORE_ULTIMA = "intervalos-ultima-leitura";

    private static final String EPISODIO = "|episodio";
    private static final String NORMAL = "|normal";

    private IntervalosStreams() {
    }

    public static void main(String[] args) {
        RegraIntervalos regra = RegraIntervalos.deConfig();
        System.out.printf("%s | episodio: IQAr > %.0f, gap %d min, grace %d min | offline: buraco > %dh %s%n",
                APPLICATION_ID, regra.iqarMinimo(), regra.gap().toMinutes(), regra.grace().toMinutes(),
                regra.offlineHoras(), regra.offlinePorEstacao().isEmpty() ? "" : "(excecoes " + regra.offlinePorEstacao() + ")");
        System.out.printf("  %s -> %s%n%n", Topicos.MEDICOES, Topicos.INTERVALOS);
        Streams.executar(topologia(regra), Streams.configuracao(APPLICATION_ID));
    }

    public static Topology topologia(RegraIntervalos regra) {
        Serde<String> texto = Serdes.String();
        Serde<Medicao> medicaoSerde = JsonSerde.de(Medicao.class);
        Serde<EpisodioParcial> episodioSerde = JsonSerde.de(EpisodioParcial.class);
        Serde<UltimaLeituraValida> ultimaSerde = JsonSerde.de(UltimaLeituraValida.class);
        Serde<IntervaloEstacao> intervaloSerde = JsonSerde.de(IntervaloEstacao.class);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, Medicao> medicoes = builder
                .stream(Topicos.MEDICOES, Consumed.with(texto, medicaoSerde))
                .filter((estacao, m) -> m != null && m.operacional(), Named.as("intervalos-operacional"));

        // ---------------------------------------------------------- episodios
        KStream<String, IntervaloEstacao> episodios = medicoes
                .selectKey((estacao, m) -> m.idEstacao() + (m.iqar() > regra.iqarMinimo() ? EPISODIO : NORMAL),
                        Named.as("intervalos-situacao-da-leitura"))
                .repartition(Repartitioned.<String, Medicao>with(texto, medicaoSerde)
                        .withName("intervalos-leitura-por-situacao")
                        .withNumberOfPartitions(1))
                .groupByKey(Grouped.with(texto, medicaoSerde))
                .windowedBy(SessionWindows.ofInactivityGapAndGrace(regra.gap(), regra.grace()))
                .aggregate(EpisodioParcial::vazio,
                        (chave, m, ep) -> ep.adicionar(m),
                        (chave, a, b) -> a.juntar(b),
                        Named.as("intervalos-sessao"),
                        Materialized.<String, EpisodioParcial, SessionStore<Bytes, byte[]>>as(STORE_EPISODIOS)
                                .withKeySerde(texto)
                                .withValueSerde(episodioSerde))
                .suppress(Suppressed.<Windowed<String>>untilWindowCloses(Suppressed.BufferConfig.unbounded())
                        .withName("intervalos-sessao-fechada"))
                .toStream(Named.as("intervalos-sessoes"))
                .filter((sessao, ep) -> ep != null && sessao.key().endsWith(EPISODIO),
                        Named.as("intervalos-so-episodios"))
                .map((sessao, ep) -> KeyValue.pair(String.valueOf(ep.idEstacao()), ep.comoIntervalo(
                                TempoDoEvento.deEpochMillis(sessao.window().start()),
                                TempoDoEvento.deEpochMillis(sessao.window().end()))),
                        Named.as("intervalos-episodio"));

        // ---------------------------------------------------------- offline
        KStream<String, IntervaloEstacao> offline = medicoes
                .groupByKey(Grouped.with(texto, medicaoSerde))
                .aggregate(UltimaLeituraValida::vazia,
                        (estacao, m, u) -> u.registrar(m, regra),
                        Named.as("intervalos-buraco"),
                        Materialized.<String, UltimaLeituraValida, KeyValueStore<Bytes, byte[]>>as(STORE_ULTIMA)
                                .withKeySerde(texto)
                                .withValueSerde(ultimaSerde)
                                .withCachingDisabled())
                .toStream(Named.as("intervalos-ultimas-leituras"))
                .filter((estacao, u) -> u != null && u.buraco() != null, Named.as("intervalos-so-buracos"))
                .mapValues(UltimaLeituraValida::comoIntervalo, Named.as("intervalos-offline"));

        // ---------------------------------------------------------- saida unica
        episodios.merge(offline, Named.as("intervalos-merge"))
                .peek((estacao, i) -> System.out.println("  >> INTERVALO " + i.tipo() + " | " + i.descricaoCurta()),
                        Named.as("intervalos-log"))
                .to(Topicos.INTERVALOS, Produced.with(texto, intervaloSerde));

        return builder.build();
    }
}
