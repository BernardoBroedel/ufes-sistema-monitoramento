package br.ufes.soe.ar.streams.lacuna;

import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.infra.Vizinhanca;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.modelo.Medicao;
import br.ufes.soe.ar.serde.JsonSerde;
import br.ufes.soe.ar.streams.Streams;
import br.ufes.soe.ar.streams.intervalos.RegraIntervalos;
import br.ufes.soe.ar.streams.vizinhanca.IntervaloVizinho;
import br.ufes.soe.ar.streams.vizinhanca.ParDeIntervalos;
import br.ufes.soe.ar.streams.vizinhanca.Pareamento;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;
import java.util.Map;

/**
 * F6 - LACUNA CRITICA DE MONITORAMENTO (algebra de Allen).
 *
 * <p>Uma estacao muda justamente enquanto a vizinha registra um episodio de
 * poluicao: provavelmente a poluicao esta passando por ali, e ninguem esta
 * medindo. Continua o argumento da etapa 1: silencio nao e ausencia de poluicao.
 *
 * <pre>
 *  ar.intervalos ─► split ─┬─ OFFLINE ──► join(GlobalKTable vizinhanca) ─► flatMap(par) ─► repartition ─┐
 *                          │                                                                         join (24 h)
 *                          └─ EPISODIO ─┬► join(GlobalKTable vizinhanca) ─► flatMap(par) ─► repartition ─┘
 *                                       │        ─► filter(Allen: se cruzam) ─► alerta RETROATIVO ─────┐
 *                                       │                                                              merge ─► to(ar.alertas)
 *                                       └► join(vizinhanca) ─► flatMap(chave = vizinha) ─► repartition │
 *                                                ─► join(KTable ultima leitura) ─► filter(muda) ───────┘
 *                                                     alerta AO VIVO
 *  ar.medicoes ─filter(operacional)─► groupByKey ─► reduce(mais recente) ─► KTable ultima leitura
 * </pre>
 *
 * <p><b>Dois gatilhos (decisao 6 de 29/11).</b>
 * <ul>
 *   <li><b>Retroativo:</b> o intervalo OFFLINE so existe quando a estacao volta
 *       (e o buraco entre leituras). E o caminho completo de Allen: offline x
 *       episodio, nos dois intervalos ja fechados.</li>
 *   <li><b>Ao vivo:</b> quando o episodio de uma estacao fecha, a topologia olha a
 *       ultima leitura de cada vizinha numa KTable ({@code reduce}). Se a vizinha
 *       ainda esta muda, o alerta sai na hora, com o periodo offline ainda aberto.</li>
 * </ul>
 * Quando a estacao volta, o gatilho retroativo confirma a lacuna; por isso a
 * mensagem diz qual dos dois gatilhos a detectou.
 *
 * <p>Uso: {@code java -cp target/monitoramento-ar.jar br.ufes.soe.ar.streams.lacuna.LacunaStreams}
 */
public final class LacunaStreams {

    public static final String APPLICATION_ID = "f6-lacuna";
    public static final String STORE_ULTIMA = "f6-ultima-leitura";

    /** Offline e episodio so sao comparados se terminam ate 24 h um do outro. */
    static final Duration JANELA_DO_PAR = Duration.ofHours(24);

    private LacunaStreams() {
    }

    public static void main(String[] args) {
        RegraIntervalos regra = RegraIntervalos.deConfig();
        System.out.printf("%s | F6: estacao offline (buraco > %dh) cruzando episodio da vizinha%n",
                APPLICATION_ID, regra.offlineHoras());
        System.out.printf("  %s + %s + %s -> %s%n", Topicos.INTERVALOS, Topicos.MEDICOES,
                Topicos.VIZINHANCA, Topicos.ALERTAS);
        Vizinhanca.publicar();
        System.out.println();
        Streams.executar(topologia(regra), Streams.configuracao(APPLICATION_ID));
    }

    public static Topology topologia(RegraIntervalos regra) {
        Serde<String> texto = Serdes.String();
        Serde<IntervaloEstacao> intervaloSerde = JsonSerde.de(IntervaloEstacao.class);
        Serde<Medicao> medicaoSerde = JsonSerde.de(Medicao.class);

        StreamsBuilder builder = new StreamsBuilder();
        GlobalKTable<String, EstacaoVizinhanca> vizinhanca = Pareamento.vizinhanca(builder, "f6-vizinhanca");

        // Split do Lab1: um ramo por tipo de intervalo.
        Map<String, KStream<String, IntervaloEstacao>> ramos = builder
                .stream(Topicos.INTERVALOS, Consumed.with(texto, intervaloSerde))
                .filter((estacao, i) -> i != null, Named.as("f6-intervalos-validos"))
                .split(Named.as("f6-"))
                .branch((estacao, i) -> i.tipo() == IntervaloEstacao.Tipo.OFFLINE, Branched.as("offline"))
                .branch((estacao, i) -> i.tipo() == IntervaloEstacao.Tipo.EPISODIO, Branched.as("episodio"))
                .noDefaultBranch();
        KStream<String, IntervaloEstacao> offline = ramos.get("f6-offline");
        KStream<String, IntervaloEstacao> episodios = ramos.get("f6-episodio");

        // ---------------------------------------------------------- retroativo
        KStream<String, Alerta> retroativo = Pareamento.porPar(offline, vizinhanca, "f6-offline")
                .join(Pareamento.porPar(episodios, vizinhanca, "f6-episodio"),
                        ParDeIntervalos::new,
                        JoinWindows.ofTimeDifferenceAndGrace(JANELA_DO_PAR, regra.grace()),
                        StreamJoined.<String, IntervaloVizinho, IntervaloVizinho>with(
                                        texto, Pareamento.SERDE, Pareamento.SERDE)
                                .withName("f6-offline-x-episodio")
                                .withStoreName("f6-offline-x-episodio"))
                .filter((par, p) -> !p.mesmaEstacao(), Named.as("f6-vizinhas-diferentes"))
                .filter((par, p) -> p.relacao().seCruzam(), Named.as("f6-allen-se-cruzam"))
                .mapValues(RegraLacuna::alertaRetroativo, Named.as("f6-alerta-retroativo"));

        // ---------------------------------------------------------- ao vivo
        KTable<String, Medicao> ultimaLeitura = builder
                .stream(Topicos.MEDICOES, Consumed.with(texto, medicaoSerde))
                .filter((estacao, m) -> m != null && m.operacional(), Named.as("f6-operacional"))
                .groupByKey(Grouped.with(texto, medicaoSerde))
                .reduce((velha, nova) -> nova.dataHoraMedicao().isAfter(velha.dataHoraMedicao()) ? nova : velha,
                        Named.as("f6-mais-recente"),
                        Materialized.<String, Medicao, KeyValueStore<Bytes, byte[]>>as(STORE_ULTIMA)
                                .withKeySerde(texto)
                                .withValueSerde(medicaoSerde));

        KStream<String, Alerta> aoVivo = Pareamento.comVizinhanca(episodios, vizinhanca, "f6-ao-vivo")
                .flatMap((estacao, iv) -> iv.estacao().vizinhas().stream()
                                .map(v -> KeyValue.pair(String.valueOf(v), iv))
                                .toList(),
                        Named.as("f6-ao-vivo-um-por-vizinha"))
                .repartition(Repartitioned.<String, IntervaloVizinho>with(texto, Pareamento.SERDE)
                        .withName("f6-ao-vivo-episodio-por-vizinha"))
                .join(ultimaLeitura, RegraLacuna.EpisodioEVizinha::new,
                        Joined.<String, IntervaloVizinho, Medicao>with(texto, Pareamento.SERDE, medicaoSerde)
                                .withName("f6-ultima-da-vizinha"))
                .filter((vizinha, ev) -> RegraLacuna.vizinhaMuda(ev, regra), Named.as("f6-vizinha-muda"))
                .mapValues(RegraLacuna::alertaAoVivo, Named.as("f6-alerta-ao-vivo"));

        // ---------------------------------------------------------- saida
        retroativo.merge(aoVivo, Named.as("f6-merge"))
                .selectKey((chave, a) -> a.tipo().name(), Named.as("f6-chave-tipo"))
                .peek((tipo, a) -> System.out.printf("  !! %s [%s] %s%n", a.tipo(), a.severidade(), a.mensagem()),
                        Named.as("f6-log"))
                .to(Topicos.ALERTAS, Produced.with(texto, JsonSerde.de(Alerta.class)));

        return builder.build();
    }
}
