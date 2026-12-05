package br.ufes.soe.ar.streams.pluma;

import br.ufes.soe.ar.allen.Intervalo;
import br.ufes.soe.ar.allen.RelacaoAllen;
import br.ufes.soe.ar.infra.Config;
import br.ufes.soe.ar.infra.Vizinhanca;
import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.Faixa;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import br.ufes.soe.ar.streams.vizinhanca.ParDeIntervalos;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Regra da F5 (propagacao de pluma), separada da topologia para poder ser testada
 * e lida sozinha.
 *
 * <p>Ha pluma de A para B, estacoes vizinhas, quando:
 * <ol>
 *   <li>o episodio de A {@linkplain RelacaoAllen#precede() precede} o de B:
 *       BEFORE (com folga de ate {@code folgaMaxima}), MEETS ou OVERLAPS. Sao as
 *       unicas relacoes de Allen com sentido de deslocamento. EQUALS, STARTS e as
 *       demais indicam piora simultanea, que e caso de F7, nao de pluma;</li>
 *   <li>na hora em que o episodio chega a B, o vento sopra de A para B, com ate
 *       {@code toleranciaGraus} de desvio (decisao 4 de 29/11: obrigatorio).</li>
 * </ol>
 *
 * @param folgaMaxima     maior folga aceita num BEFORE
 * @param toleranciaGraus desvio maximo entre o rumo A->B e para onde o vento sopra
 * @param grace           tolerancia a atrasos no join dos pares
 */
public record RegraPluma(Duration folgaMaxima, double toleranciaGraus, Duration grace) {

    public static RegraPluma deConfig() {
        return new RegraPluma(
                Duration.ofHours(Config.inteiro("f5.folga.maxima.horas")),
                Config.decimal("f5.vento.tolerancia.graus"),
                Duration.ofMinutes(Config.inteiro("janelas.grace.minutos")));
    }

    /** Passo 1: a relacao de Allen tem sentido de deslocamento de A para B? */
    public boolean ehPropagacao(ParDeIntervalos p) {
        RelacaoAllen r = p.relacao();
        if (!r.precede()) {
            return false;
        }
        Intervalo a = p.a().intervalo().intervalo();
        Intervalo b = p.b().intervalo().intervalo();
        return r != RelacaoAllen.BEFORE || a.folgaAte(b).compareTo(folgaMaxima) <= 0;
    }

    /** Passo 2: o vento confirma o deslocamento? */
    public boolean ventoConfirma(ParDeIntervalos p, CondicaoClima clima) {
        return Vizinhanca.ventoSopraDeAParaB(p.a().estacao(), p.b().estacao(),
                clima.ventoDirecao(), toleranciaGraus);
    }

    /** O alerta fica com a estacao de DESTINO, que e onde a pluma esta chegando. */
    public static Alerta alerta(ParDeIntervalos p, CondicaoClima clima) {
        IntervaloEstacao origem = p.a().intervalo();
        IntervaloEstacao destino = p.b().intervalo();
        RelacaoAllen r = p.relacao();
        long defasagem = Duration.between(origem.intervalo().inicio(), destino.intervalo().inicio()).toHours();
        Faixa faixa = Faixa.doIqar(destino.pico());

        String mensagem = ("Pluma de %s chegando a %s: episodio %s %s episodio %s (Allen %s, %s), "
                + "defasagem de %dh, vento %s %.1f km/h. Pico de %.1f em %s.")
                .formatted(origem.localizacao(), destino.localizacao(),
                        origem.intervalo(), r.descricao(), destino.intervalo(), r.name(), r.simbolo(),
                        defasagem, clima.direcaoCardeal(), clima.ventoVelocidade(),
                        destino.pico(), destino.localizacao());

        return new Alerta(
                Alerta.Tipo.F5_PLUMA,
                faixa.exigeAtencaoAlta() ? Alerta.Severidade.ALTA : Alerta.Severidade.MEDIA,
                destino.idEstacao(),
                destino.localizacao(),
                destino.municipio(),
                destino.poluente(),
                destino.pico(),
                faixa.rotulo(),
                mensagem,
                Instant.now())
                .envolvendo(List.of(origem.idEstacao(), destino.idEstacao()), r.name());
    }
}
