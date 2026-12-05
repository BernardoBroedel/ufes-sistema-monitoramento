package br.ufes.soe.ar.infra;

import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Quais estacoes sao vizinhas, para F5 (pluma) e F6 (lacuna).
 *
 * <p>A cadeia segue o vento predominante na Grande Vitoria, a brisa do mar de NE,
 * que empurra a poluicao para SW (decisao 3 de 29/11):
 * <pre>
 *   Laranjeiras ─ Carapina ─ Jardim Camburi ─ Enseada do Sua ─ Vitoria-Centro ─┬─ IBES (Vila Velha)
 *        │                                                                     └─ Vila Capixaba (Cariacica)
 *   Cidade Continental
 * </pre>
 *
 * <p>A lista vive no codigo, mas e PUBLICADA no topico compactado
 * {@code ar.vizinhanca} e as topologias a leem como GlobalKTable: cada instancia
 * tem a tabela inteira, sem repartition. Mudar a vizinhanca e publicar de novo,
 * sem redeploy das topologias.
 */
public final class Vizinhanca {

    /** Os 7 pares, sem direcao. */
    public static final List<int[]> PARES = List.of(
            new int[] {1, 2},   // Laranjeiras - Carapina
            new int[] {1, 9},   // Laranjeiras - Cidade Continental
            new int[] {2, 3},   // Carapina - Jardim Camburi
            new int[] {3, 4},   // Jardim Camburi - Enseada do Sua
            new int[] {4, 5},   // Enseada do Sua - Vitoria-Centro
            new int[] {5, 6},   // Vitoria-Centro - Vila Velha (IBES)
            new int[] {5, 8}    // Vitoria-Centro - Vila Capixaba
    );

    private Vizinhanca() {
    }

    /** Uma entrada por estacao da Grande Vitoria, com a lista de vizinhas. */
    public static List<EstacaoVizinhanca> todas() {
        Map<Integer, List<Integer>> vizinhas = new TreeMap<>();
        for (int id : Estacoes.GRANDE_VITORIA) {
            vizinhas.put(id, new ArrayList<>());
        }
        for (int[] p : PARES) {
            vizinhas.get(p[0]).add(p[1]);
            vizinhas.get(p[1]).add(p[0]);
        }
        return vizinhas.entrySet().stream()
                .map(e -> new EstacaoVizinhanca(e.getKey(),
                        Estacoes.localizacao(e.getKey()), Estacoes.municipio(e.getKey()),
                        Estacoes.latitude(e.getKey()), Estacoes.longitude(e.getKey()),
                        e.getValue().stream().sorted().toList()))
                .toList();
    }

    /** Chave do par, igual nos dois sentidos: {@code par(4, 3) = par(3, 4) = "3-4"}. */
    public static String par(int a, int b) {
        return Math.min(a, b) + "-" + Math.max(a, b);
    }

    /** Publica a vizinhanca em {@code ar.vizinhanca}. Idempotente (topico compactado). */
    public static void publicar() {
        try (KafkaProducer<String, EstacaoVizinhanca> produtor =
                     br.ufes.soe.ar.consumidor.Kafka.produtor()) {
            for (EstacaoVizinhanca e : todas()) {
                produtor.send(new ProducerRecord<>(Topicos.VIZINHANCA,
                        String.valueOf(e.idEstacao()), e));
            }
            produtor.flush();
        }
        System.out.printf("  vizinhanca publicada em %s (%d pares)%n", Topicos.VIZINHANCA, PARES.size());
    }

    /**
     * Rumo de A para B, em graus a partir do norte (0 = N, 90 = E), pela formula
     * do azimute inicial. Nas distancias da Grande Vitoria (poucos km) e
     * praticamente o rumo "no mapa".
     */
    public static double rumo(double latA, double lonA, double latB, double lonB) {
        double f1 = Math.toRadians(latA);
        double f2 = Math.toRadians(latB);
        double dl = Math.toRadians(lonB - lonA);
        double y = Math.sin(dl) * Math.cos(f2);
        double x = Math.cos(f1) * Math.sin(f2) - Math.sin(f1) * Math.cos(f2) * Math.cos(dl);
        return (Math.toDegrees(Math.atan2(y, x)) + 360) % 360;
    }

    /** Menor diferenca entre dois angulos, de 0 a 180 graus. */
    public static double diferencaAngular(double a, double b) {
        double d = Math.abs(a - b) % 360;
        return d > 180 ? 360 - d : d;
    }

    /**
     * true se o vento, que VEM de {@code direcaoVento} (convencao meteorologica),
     * sopra de A para B com ate {@code tolerancia} graus de desvio.
     */
    public static boolean ventoSopraDeAParaB(EstacaoVizinhanca a, EstacaoVizinhanca b,
                                             int direcaoVento, double tolerancia) {
        double paraOnde = (direcaoVento + 180) % 360;
        double r = rumo(a.latitude(), a.longitude(), b.latitude(), b.longitude());
        return diferencaAngular(r, paraOnde) <= tolerancia;
    }
}
