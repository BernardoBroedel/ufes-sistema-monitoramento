package br.ufes.soe.ar.modelo;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;

/**
 * Saida unificada das sete funcionalidades. Publicado em {@code ar.alertas},
 * chaveado pelo {@code tipo}, e consumido pelo notificador (CSV + painel HTTP).
 *
 * <p>As situacoes compostas do Trabalho 2 envolvem mais de uma estacao. Os dois
 * ultimos campos levam isso de forma estruturada, para o mapa do painel desenhar a
 * situacao sem precisar ler o texto da mensagem:
 * <ul>
 *   <li>{@code estacoesRelacionadas}: F5 = [origem, destino]; F6 = [estacao muda,
 *       estacao do episodio]; F7 = as estacoes em episodio;</li>
 *   <li>{@code relacaoAllen}: a relacao que caracterizou a situacao (F5 e F6).</li>
 * </ul>
 * F1 a F4 usam o construtor de 10 campos e os deixam nulos.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record Alerta(
        Tipo tipo,
        Severidade severidade,
        int idEstacao,
        String localizacao,
        String municipio,
        String poluente,
        double iqar,
        String faixa,
        String mensagem,
        Instant dataHora,
        List<Integer> estacoesRelacionadas,
        String relacaoAllen
) {

    public Alerta {
        estacoesRelacionadas = estacoesRelacionadas == null ? null : List.copyOf(estacoesRelacionadas);
    }

    /** Alerta de uma estacao so (F1 a F4). */
    public Alerta(Tipo tipo, Severidade severidade, int idEstacao, String localizacao, String municipio,
                  String poluente, double iqar, String faixa, String mensagem, Instant dataHora) {
        this(tipo, severidade, idEstacao, localizacao, municipio, poluente, iqar, faixa, mensagem, dataHora,
                null, null);
    }

    /** O mesmo alerta, com as estacoes envolvidas e a relacao de Allen. */
    public Alerta envolvendo(List<Integer> estacoes, String relacao) {
        return new Alerta(tipo, severidade, idEstacao, localizacao, municipio, poluente, iqar, faixa,
                mensagem, dataHora, estacoes, relacao);
    }

    /**
     * Uma constante por funcionalidade: F1 a F4 da etapa 1 (secao 7 da proposta)
     * e F5 a F7 do Trabalho 2, detectadas por topologias Kafka Streams.
     */
    public enum Tipo {
        F1_SUBIDA_ACELERADA,
        F2_MUDANCA_FAIXA,
        F3_ESTACAO_OFFLINE,
        F4_ESTAGNACAO,
        F5_PLUMA,
        F6_LACUNA_MONITORAMENTO,
        F7_EPISODIO_REGIONAL
    }

    public enum Severidade {
        BAIXA, MEDIA, ALTA
    }

    /**
     * Linha do arquivo CSV (funcionalidade desejavel 10.1 da proposta).
     *
     * <p>Separador ponto e virgula e decimal com virgula: e a convencao brasileira,
     * e faz o Excel em pt-BR abrir o arquivo com um duplo clique, sem assistente de
     * importacao. Usar virgula como separador junto com o locale pt-BR quebraria o
     * arquivo — um IQAr de 20,91 viraria duas colunas.
     */
    @JsonIgnore
    public String paraCsv() {
        return String.join(";",
                HORARIO.format(dataHora),
                tipo.name(),
                severidade.name(),
                String.valueOf(idEstacao),
                escapar(localizacao),
                escapar(municipio),
                escapar(poluente),
                String.format(BRASIL, "%.2f", iqar),
                escapar(faixa),
                escapar(mensagem),
                estacoesRelacionadas == null ? "" : estacoesRelacionadas.stream()
                        .map(String::valueOf).collect(java.util.stream.Collectors.joining(",", "\"", "\"")),
                relacaoAllen == null ? "" : relacaoAllen);
    }

    /**
     * As duas colunas finais sao do Trabalho 2. Um {@code alertas.csv} antigo
     * continua abrindo: as linhas dele so tem as colunas a menos no fim.
     */
    public static String cabecalhoCsv() {
        return "dataHora;tipo;severidade;idEstacao;localizacao;municipio;"
                + "poluente;iqar;faixa;mensagem;estacoesRelacionadas;relacaoAllen";
    }

    private static final Locale BRASIL = Locale.of("pt", "BR");

    /** Horario local, e nao o Instant em UTC: quem le a planilha esta em Vitoria. */
    private static final DateTimeFormatter HORARIO =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
                    .withZone(ZoneId.systemDefault());

    /** Envolve em aspas e duplica aspas internas, conforme RFC 4180. */
    private static String escapar(String s) {
        if (s == null) {
            return "";
        }
        return '"' + s.replace("\"", "\"\"") + '"';
    }
}
