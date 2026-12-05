package br.ufes.soe.ar.streams.pluma;

import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.infra.Vizinhanca;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.serde.JsonSerde;
import br.ufes.soe.ar.streams.Streams;
import br.ufes.soe.ar.streams.vizinhanca.IntervaloVizinho;
import br.ufes.soe.ar.streams.vizinhanca.ParDeIntervalos;
import br.ufes.soe.ar.streams.vizinhanca.Pareamento;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;

/**
 * F5 - PROPAGACAO DE PLUMA ENTRE ESTACOES VIZINHAS (algebra de Allen).
 *
 * <p>Uma massa de ar poluido se desloca com o vento. Na rede, isso aparece como
 * episodios em sequencia no espaco e no tempo: a estacao A piora, a vizinha B
 * piora logo depois, e o vento sopra de A para B. Nenhuma estacao sozinha revela
 * isso; o evento composto e "a poluicao esta CHEGANDO de A".
 *
 * <pre>
 *  ar.intervalos ─filter(EPISODIO)─► join(GlobalKTable vizinhanca) ─► flatMap(chave = par) ─► repartition
 *        ─► join consigo mesmo (JoinWindows 24 h)        stream-stream: episodios de duas vizinhas
 *        ─► filter(estacoes diferentes)
 *        ─► filter(Allen: BEFORE com folga &lt;= 3 h, MEETS ou OVERLAPS)
 *        ─► join(GlobalKTable clima.por-hora, hora em que chega a B)
 *        ─► filter(vento sopra de A para B, +-45 graus)
 *        ─► map(Alerta F5) ─► peek ─► to(ar.alertas)
 * </pre>
 *
 * <p><b>O self-join e a orientacao do par.</b> O stream de pares e juntado com ele
 * mesmo: quando o episodio de B chega, ele encontra o de A ja guardado na janela,
 * e o Streams emite o par nas duas ordens, (A, B) e (B, A). Como a relacao de
 * (B, A) e a inversa da de (A, B), so uma das duas ordens "precede", e o alerta
 * sai uma vez, ja com a origem e o destino certos.
 *
 * <p><b>Dependencias.</b> Os episodios vem da topologia {@code IntervalosStreams},
 * e o clima por hora vem da {@code EstagnacaoStreams} (F4), que publica
 * {@code clima.por-hora}. A vizinhanca e publicada por esta aplicacao ao subir.
 *
 * <p>Uso: {@code java -cp target/monitoramento-ar.jar br.ufes.soe.ar.streams.pluma.PlumaStreams}
 */
public final class PlumaStreams {

    public static final String APPLICATION_ID = "f5-pluma";

    /** Dois episodios de vizinhas so sao comparados se terminam ate 24 h um do outro. */
    static final Duration JANELA_DO_PAR = Duration.ofHours(24);

    private PlumaStreams() {
    }

    public static void main(String[] args) {
        RegraPluma regra = RegraPluma.deConfig();
        System.out.printf("%s | F5: episodio de A precede o de B (BEFORE ate %dh, MEETS, OVERLAPS) "
                        + "e vento de A para B (+-%.0f graus)%n",
                APPLICATION_ID, regra.folgaMaxima().toHours(), regra.toleranciaGraus());
        System.out.printf("  %s + %s + %s -> %s%n", Topicos.INTERVALOS, Topicos.VIZINHANCA,
                Topicos.CLIMA_POR_HORA, Topicos.ALERTAS);
        Vizinhanca.publicar();
        System.out.println();
        Streams.executar(topologia(regra), Streams.configuracao(APPLICATION_ID));
    }

    public static Topology topologia(RegraPluma regra) {
        Serde<String> texto = Serdes.String();
        Serde<IntervaloEstacao> intervaloSerde = JsonSerde.de(IntervaloEstacao.class);
        Serde<CondicaoClima> climaSerde = JsonSerde.de(CondicaoClima.class);

        StreamsBuilder builder = new StreamsBuilder();
        GlobalKTable<String, EstacaoVizinhanca> vizinhanca = Pareamento.vizinhanca(builder, "f5-vizinhanca");
        GlobalKTable<String, CondicaoClima> clima = builder.globalTable(Topicos.CLIMA_POR_HORA,
                Consumed.with(texto, climaSerde),
                Materialized.<String, CondicaoClima, KeyValueStore<Bytes, byte[]>>as("f5-clima-por-hora")
                        .withKeySerde(texto)
                        .withValueSerde(climaSerde));

        KStream<String, IntervaloEstacao> episodios = builder
                .stream(Topicos.INTERVALOS, Consumed.with(texto, intervaloSerde))
                .filter((estacao, i) -> i != null && i.ehEpisodio(), Named.as("f5-so-episodios"));

        KStream<String, IntervaloVizinho> porPar = Pareamento.porPar(episodios, vizinhanca, "f5-episodio");

        porPar.join(porPar, ParDeIntervalos::new,
                        JoinWindows.ofTimeDifferenceAndGrace(JANELA_DO_PAR, regra.grace()),
                        StreamJoined.<String, IntervaloVizinho, IntervaloVizinho>with(
                                        texto, Pareamento.SERDE, Pareamento.SERDE)
                                .withName("f5-pares")
                                .withStoreName("f5-pares"))
                .filter((par, p) -> !p.mesmaEstacao(), Named.as("f5-vizinhas-diferentes"))
                .filter((par, p) -> regra.ehPropagacao(p), Named.as("f5-allen-precede"))
                .join(clima,
                        (par, p) -> TempoDoEvento.chaveHora(p.b().intervalo().intervalo().inicio()),
                        PlumaComClima::new,
                        Named.as("f5-clima-na-chegada"))
                .filter((par, pc) -> regra.ventoConfirma(pc.par(), pc.clima()), Named.as("f5-vento-de-a-para-b"))
                .map((par, pc) -> KeyValue.pair(Alerta.Tipo.F5_PLUMA.name(), RegraPluma.alerta(pc.par(), pc.clima())),
                        Named.as("f5-alerta"))
                .peek((tipo, a) -> System.out.printf("  !! %s [%s] %s%n", a.tipo(), a.severidade(), a.mensagem()),
                        Named.as("f5-log"))
                .to(Topicos.ALERTAS, Produced.with(texto, JsonSerde.de(Alerta.class)));

        return builder.build();
    }

    /** Valor intermediario, so em memoria (nao passa por topico). */
    record PlumaComClima(ParDeIntervalos par, CondicaoClima clima) {
    }
}
