package br.ufes.soe.ar.streams.estagnacao;

import br.ufes.soe.ar.infra.Config;

/**
 * Limiares da F4, lidos de {@code config.properties} (chaves {@code f4.*}).
 *
 * <p>Ficam num objeto proprio para que a logica da sequencia possa ser testada
 * com valores conhecidos, sem depender do arquivo de configuracao.
 *
 * @param horas              horas consecutivas acima do limite (f4.janela.horas)
 * @param iqarMinimo         IQAr que precisa ser superado em cada hora
 * @param ventoMaximo        vento medio da janela tem que ficar abaixo disto (km/h)
 * @param chuvaMaxima        chuva acumulada na janela nao pode passar disto (mm)
 * @param climaValidadeHoras por quanto tempo a ultima condicao conhecida substitui
 *                           a hora que ainda nao tem clima
 */
public record RegraEstagnacao(
        int horas,
        double iqarMinimo,
        double ventoMaximo,
        double chuvaMaxima,
        int climaValidadeHoras
) {

    public static RegraEstagnacao deConfig() {
        return new RegraEstagnacao(
                Config.inteiro("f4.janela.horas"),
                Config.decimal("f4.iqar.minimo"),
                Config.decimal("f4.vento.maximo"),
                Config.decimal("f4.chuva.maxima"),
                Config.inteiro("f4.clima.validade.horas"));
    }

    public String descricao() {
        return "IQAr > %.0f por %dh, vento medio < %.1f km/h, chuva <= %.1f mm"
                .formatted(iqarMinimo, horas, ventoMaximo, chuvaMaxima);
    }
}
