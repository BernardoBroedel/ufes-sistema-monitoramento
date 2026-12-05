package br.ufes.soe.ar.streams.estagnacao;

import br.ufes.soe.ar.infra.TempoDoEvento;
import br.ufes.soe.ar.infra.Topicos;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.EventoEstagnacao;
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
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * F4 - EPISODIO DE ESTAGNACAO ATMOSFERICA, agora como topologia Kafka Streams.
 *
 * <p><i>"Caso o IQAr de uma estacao permaneca acima de 40 por 6 horas consecutivas,
 * sob vento fraco e sem chuva, o sistema deve inferir um episodio de estagnacao
 * atmosferica, publicar esse evento derivado no Kafka e recomendar restricao de
 * atividades ao ar livre na regiao."</i>
 *
 * <p>Substitui o {@code CorrelacionadorEstagnacao} da etapa 1, que fazia o mesmo
 * com um consumer, duas threads e mapas em memoria. Aqui o estado vive em state
 * stores (RocksDB + changelog no cluster) e a sincronizacao entre as duas fontes
 * e feita pelo proprio Streams, pelo tempo do evento.
 *
 * <pre>
 *  clima.condicoes ─filter─► selectKey(hora) ─► to(clima.por-hora)
 *                                                      │
 *                                     table(clima.por-hora)   KTable, store f4-clima-por-hora
 *                                                      │
 *  ar.medicoes ─filter(operacional)─► map(chave = hora) ─► leftJoin ─► selectKey(idEstacao)
 *        ─► groupByKey ─► aggregate(SequenciaEstagnacao)     store f4-sequencia
 *        ─► toStream ─► filter(confirmou) ─► mapValues(evento) ─► peek ─► to(ar.eventos-derivados)
 * </pre>
 *
 * <p><b>O join segue o Lab2 (UserLocationTemp).</b> O clima e uma KTable com chave
 * = hora cheia. A medicao troca de chave para a sua hora com {@code map}, e o
 * Streams cria sozinho o topico de repartition, que deixa medicao e clima da mesma
 * hora co-particionados. Depois do join, {@code selectKey} devolve a chave da
 * estacao para a agregacao.
 *
 * <p><b>Por que {@code leftJoin}.</b> Com join interno, uma hora sem clima na
 * tabela sumiria do stream e abriria um buraco na sequencia, quebrando um episodio
 * em andamento. Com o left join a medicao segue, e a sequencia decide o que fazer
 * sem clima (ver {@link SequenciaEstagnacao}).
 *
 * <p><b>Por que sem cache na store da sequencia.</b> O evento so existe na
 * atualizacao que confirmou o episodio. Com cache, essa atualizacao poderia ser
 * sobrescrita pela seguinte antes do flush ("event coalescing") e o evento se
 * perderia. A store desliga o cache explicitamente, independente da configuracao
 * global.
 *
 * <p>O consumidor {@code AlertaEstagnacao} continua lendo {@code ar.eventos-derivados}
 * e transformando o evento em alerta: o formato do {@link EventoEstagnacao} nao mudou.
 *
 * <p>Uso: {@code java -cp target/monitoramento-ar.jar br.ufes.soe.ar.streams.estagnacao.EstagnacaoStreams}
 * (com {@code -Dapp.novo=1} para reprocessar os topicos desde o inicio).
 */
public final class EstagnacaoStreams {

    public static final String APPLICATION_ID = "f4-estagnacao";

    /** State stores, com nome fixo para aparecerem legiveis no describe() e no cluster. */
    public static final String STORE_CLIMA = "f4-clima-por-hora";
    public static final String STORE_SEQUENCIA = "f4-sequencia";

    private EstagnacaoStreams() {
    }

    public static void main(String[] args) {
        RegraEstagnacao regra = RegraEstagnacao.deConfig();
        System.out.printf("%s | F4: %s%n", APPLICATION_ID, regra.descricao());
        System.out.printf("  %s + %s -> %s%n%n", Topicos.MEDICOES, Topicos.CLIMA, Topicos.DERIVADOS);
        Streams.executar(topologia(regra), Streams.configuracao(APPLICATION_ID));
    }

    public static Topology topologia(RegraEstagnacao regra) {
        Serde<String> texto = Serdes.String();
        Serde<Medicao> medicaoSerde = JsonSerde.de(Medicao.class);
        Serde<CondicaoClima> climaSerde = JsonSerde.de(CondicaoClima.class);
        Serde<MedicaoComClima> enriquecidaSerde = JsonSerde.de(MedicaoComClima.class);
        Serde<SequenciaEstagnacao> sequenciaSerde = JsonSerde.de(SequenciaEstagnacao.class);
        Serde<EventoEstagnacao> eventoSerde = JsonSerde.de(EventoEstagnacao.class);

        StreamsBuilder builder = new StreamsBuilder();

        // 1. Clima rechaveado pela hora cheia. Operacoes sem estado.
        builder.stream(Topicos.CLIMA, Consumed.with(texto, climaSerde))
                .filter((chave, c) -> c != null && c.dataHora() != null)
                .selectKey((chave, c) -> TempoDoEvento.chaveHora(c.dataHora()))
                .to(Topicos.CLIMA_POR_HORA, Produced.with(texto, climaSerde));

        // 2. O mesmo clima lido como KTable: a ultima condicao de cada hora.
        KTable<String, CondicaoClima> climaPorHora = builder.table(Topicos.CLIMA_POR_HORA,
                Consumed.with(texto, climaSerde),
                Materialized.<String, CondicaoClima, KeyValueStore<Bytes, byte[]>>as(STORE_CLIMA)
                        .withKeySerde(texto)
                        .withValueSerde(climaSerde));

        // 3. Medicoes: filtro, troca de chave, join com o clima e volta para a estacao.
        builder.stream(Topicos.MEDICOES, Consumed.with(texto, medicaoSerde))
                .filter((estacao, m) -> m != null && m.operacional())
                .map((estacao, m) -> KeyValue.pair(TempoDoEvento.chaveHora(m.dataHoraMedicao()), m))
                .leftJoin(climaPorHora, MedicaoComClima::new,
                        Joined.with(texto, medicaoSerde, climaSerde).withName("f4-medicao-por-hora"))
                .selectKey((hora, mc) -> String.valueOf(mc.medicao().idEstacao()))

                // 4. Uma sequencia por estacao. Operacao com estado.
                .groupByKey(Grouped.with("f4-medicao-por-estacao", texto, enriquecidaSerde))
                .aggregate(SequenciaEstagnacao::vazia,
                        (estacao, mc, sequencia) -> sequencia.registrar(mc, regra),
                        Materialized.<String, SequenciaEstagnacao, KeyValueStore<Bytes, byte[]>>as(STORE_SEQUENCIA)
                                .withKeySerde(texto)
                                .withValueSerde(sequenciaSerde)
                                .withCachingDisabled())

                // 5. So a atualizacao que confirmou o episodio vira evento derivado.
                .toStream()
                .filter((estacao, s) -> s != null && s.evento() != null)
                .mapValues(SequenciaEstagnacao::evento)
                .peek((estacao, e) -> System.out.printf("  >> DERIVADO %s | %s%n",
                        e.tipo(), e.descricaoCurta()))
                .to(Topicos.DERIVADOS, Produced.with(texto, eventoSerde));

        return builder.build();
    }
}
