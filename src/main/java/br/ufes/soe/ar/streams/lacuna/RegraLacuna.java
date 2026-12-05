package br.ufes.soe.ar.streams.lacuna;

import br.ufes.soe.ar.allen.Allen;
import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.allen.RelacaoAllen;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.Faixa;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.modelo.Medicao;
import br.ufes.soe.ar.streams.intervalos.RegraIntervalos;
import br.ufes.soe.ar.streams.vizinhanca.IntervaloVizinho;
import br.ufes.soe.ar.streams.vizinhanca.ParDeIntervalos;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Regra da F6 (lacuna critica de monitoramento): uma estacao MUDA enquanto a
 * vizinha registra um episodio. A algebra de Allen nao e so filtro aqui: a relacao
 * entre o periodo offline e o episodio diz QUANTO do episodio ficou sem cobertura,
 * e isso define a severidade.
 *
 * <pre>
 *   periodo offline x episodio          severidade
 *   CONTAINS, EQUALS, STARTED_BY,       ALTA   o episodio inteiro passou sem a vizinha medir
 *   FINISHED_BY
 *   OVERLAPS, OVERLAPPED_BY, DURING,    MEDIA  parte do episodio ficou sem cobertura
 *   STARTS, FINISHES
 *   BEFORE, MEETS e inversas            -      nao se cruzam: nao e lacuna
 * </pre>
 *
 * <p>STARTED_BY e FINISHED_BY tambem sao ALTA: neles o offline comeca (ou termina)
 * junto com o episodio e cobre o resto dele, entao o episodio inteiro fica sem
 * cobertura, como em CONTAINS.
 */
public final class RegraLacuna {

    /** Relacoes (offline x episodio) em que o episodio inteiro ficou sem cobertura. */
    static final Set<RelacaoAllen> EPISODIO_INTEIRO = EnumSet.of(
            RelacaoAllen.CONTAINS, RelacaoAllen.EQUALS,
            RelacaoAllen.STARTED_BY, RelacaoAllen.FINISHED_BY);

    private RegraLacuna() {
    }

    public static Alerta.Severidade severidade(RelacaoAllen offlineXEpisodio) {
        return EPISODIO_INTEIRO.contains(offlineXEpisodio) ? Alerta.Severidade.ALTA : Alerta.Severidade.MEDIA;
    }

    // ------------------------------------------------------ gatilho retroativo

    /**
     * O par veio do join offline x episodio ({@code a} = offline, {@code b} =
     * episodio). Detectado quando a estacao VOLTA: o intervalo offline so existe
     * depois que o buraco se fecha.
     */
    public static Alerta alertaRetroativo(ParDeIntervalos par) {
        IntervaloEstacao offline = par.a().intervalo();
        IntervaloEstacao episodio = par.b().intervalo();
        RelacaoAllen r = par.relacao();
        String mensagem = ("Lacuna critica (confirmada no retorno da estacao): %s ficou sem dados em %s, "
                + "durante episodio em %s %s com pico de %.1f. Allen: offline %s episodio (%s, %s)%s.")
                .formatted(offline.localizacao(), offline.intervalo(),
                        episodio.localizacao(), episodio.intervalo(), episodio.pico(),
                        r.descricao(), r.name(), r.simbolo(), complemento(r));
        return alerta(offline.idEstacao(), offline.localizacao(), offline.municipio(), episodio, r, mensagem);
    }

    // ------------------------------------------------------ gatilho ao vivo

    /** O episodio de uma estacao e a ultima leitura valida de uma vizinha dela. */
    public record EpisodioEVizinha(IntervaloVizinho episodio, Medicao ultimaDaVizinha) {

        /**
         * Periodo offline ainda ABERTO da vizinha: da hora seguinte a ultima
         * leitura ate uma hora depois do fim do episodio (no momento da checagem
         * ela continua muda, entao o offline vai alem do episodio).
         */
        Intervalo offlineAberto() {
            LocalDateTime inicio = ultimaDaVizinha.dataHoraMedicao().plus(Intervalo.HORA);
            LocalDateTime fim = episodio.intervalo().intervalo().fim().plus(Intervalo.HORA);
            return inicio.isBefore(fim) ? new Intervalo(inicio, fim) : null;
        }
    }

    /**
     * A vizinha estava muda quando o episodio terminou? Mesmo criterio do
     * intervalo offline: sem leitura valida por mais que o limite da estacao.
     */
    public static boolean vizinhaMuda(EpisodioEVizinha ev, RegraIntervalos regra) {
        Medicao ultima = ev.ultimaDaVizinha();
        Intervalo episodio = ev.episodio().intervalo().intervalo();
        Duration semDados = Duration.between(ultima.dataHoraMedicao(), episodio.fim());
        Intervalo offline = ev.offlineAberto();
        return offline != null
                && semDados.compareTo(Duration.ofHours(regra.limiteOffline(ultima.idEstacao()))) > 0
                && Allen.relacao(offline, episodio).seCruzam();
    }

    public static Alerta alertaAoVivo(EpisodioEVizinha ev) {
        Medicao ultima = ev.ultimaDaVizinha();
        IntervaloEstacao episodio = ev.episodio().intervalo();
        RelacaoAllen r = Allen.relacao(ev.offlineAberto(), episodio.intervalo());
        String mensagem = ("Lacuna critica: %s sem dados desde %s (ultima leitura %s), durante episodio em "
                + "%s %s com pico de %.1f. Allen: offline %s episodio (%s, %s)%s.")
                .formatted(ultima.localizacao(), ev.offlineAberto().inicio(), ultima.dataHoraMedicao(),
                        episodio.localizacao(), episodio.intervalo(), episodio.pico(),
                        r.descricao(), r.name(), r.simbolo(), complemento(r));
        return alerta(ultima.idEstacao(), ultima.localizacao(), ultima.municipio(), episodio, r, mensagem);
    }

    // ------------------------------------------------------ comum

    private static String complemento(RelacaoAllen r) {
        return EPISODIO_INTEIRO.contains(r)
                ? " - o episodio inteiro ficou sem cobertura na vizinha"
                : " - parte do episodio ficou sem cobertura na vizinha";
    }

    /** O alerta e da estacao MUDA; IQAr e poluente sao os do episodio que ela nao viu. */
    private static Alerta alerta(int idMuda, String localizacao, String municipio,
                                 IntervaloEstacao episodio, RelacaoAllen r, String mensagem) {
        return new Alerta(
                Alerta.Tipo.F6_LACUNA_MONITORAMENTO,
                severidade(r),
                idMuda,
                localizacao,
                municipio,
                episodio.poluente(),
                episodio.pico(),
                Faixa.doIqar(episodio.pico()).rotulo(),
                mensagem,
                Instant.now())
                .envolvendo(List.of(idMuda, episodio.idEstacao()), r.name());
    }
}
