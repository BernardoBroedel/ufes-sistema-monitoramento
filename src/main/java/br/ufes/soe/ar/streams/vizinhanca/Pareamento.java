package br.ufes.soe.ar.streams.vizinhanca;

import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.infra.Vizinhanca;
import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Passo comum a F5 e F6: levar cada intervalo para as chaves dos pares de
 * estacoes de que ele faz parte, para que o join stream-stream junte os
 * intervalos de duas vizinhas.
 *
 * <pre>
 *   intervalo (chave = idEstacao)
 *     ─► join(GlobalKTable ar.vizinhanca)   stream-GlobalKTable: coordenadas e vizinhas
 *     ─► flatMap: um registro por vizinha, chave = par ("3-4")
 *     ─► repartition                         co-particiona pela chave do par
 * </pre>
 *
 * <p>A Enseada do Sua (4) e vizinha de Jardim Camburi (3) e de Vitoria-Centro (5):
 * cada intervalo dela sai duas vezes, nas chaves {@code 3-4} e {@code 4-5}. Um
 * intervalo de Jardim Camburi tambem cai em {@code 3-4}, e e ali que os dois se
 * encontram.
 */
public final class Pareamento {

    public static final Serde<IntervaloVizinho> SERDE = JsonSerde.de(IntervaloVizinho.class);

    private Pareamento() {
    }

    /** GlobalKTable da vizinhanca: copia completa em cada instancia. */
    public static GlobalKTable<String, EstacaoVizinhanca> vizinhanca(StreamsBuilder builder, String store) {
        Serde<EstacaoVizinhanca> serde = JsonSerde.de(EstacaoVizinhanca.class);
        return builder.globalTable(Topicos.VIZINHANCA, Consumed.with(Serdes.String(), serde),
                Materialized.<String, EstacaoVizinhanca, KeyValueStore<Bytes, byte[]>>as(store)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(serde));
    }

    /** Junta cada intervalo com a sua estacao na vizinhanca, ainda com chave = idEstacao. */
    public static KStream<String, IntervaloVizinho> comVizinhanca(
            KStream<String, IntervaloEstacao> intervalos,
            GlobalKTable<String, EstacaoVizinhanca> vizinhanca, String nome) {
        return intervalos.join(vizinhanca,
                (estacao, i) -> String.valueOf(i.idEstacao()),
                IntervaloVizinho::new,
                Named.as(nome + "-com-vizinhanca"));
    }

    /** Um registro por vizinha, com chave = par, ja co-particionado. */
    public static KStream<String, IntervaloVizinho> porPar(
            KStream<String, IntervaloEstacao> intervalos,
            GlobalKTable<String, EstacaoVizinhanca> vizinhanca, String nome) {
        return comVizinhanca(intervalos, vizinhanca, nome)
                .flatMap((estacao, iv) -> iv.estacao().vizinhas().stream()
                                .map(v -> KeyValue.pair(Vizinhanca.par(iv.intervalo().idEstacao(), v), iv))
                                .toList(),
                        Named.as(nome + "-um-por-vizinha"))
                .repartition(Repartitioned.<String, IntervaloVizinho>with(Serdes.String(), SERDE)
                        .withName(nome + "-por-par"));
    }
}
