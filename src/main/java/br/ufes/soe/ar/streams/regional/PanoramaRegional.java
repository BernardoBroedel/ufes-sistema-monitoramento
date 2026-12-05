package br.ufes.soe.ar.streams.regional;

import br.ufes.soe.ar.modelo.Alerta;
import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.Faixa;
import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Valor agregado de uma janela tumbling de 1 h da F7: todas as estacoes que
 * reportaram leitura valida naquela hora.
 *
 * <p>Guarda TODAS as estacoes operando, e nao so as ruins, porque a regra e
 * proporcional (decisao 8 de 29/11): pelo menos {@code minimo} estacoes em Moderada
 * ou pior E pelo menos metade das que estao operando. Uma estacao offline nao
 * manda leitura e, portanto, nao entra na conta: estacoes caidas nao escondem um
 * episodio regional.
 *
 * <p>E um conjunto por estacao (mapa por id), e nao um {@code count}: o
 * {@code count} contaria leituras, e uma estacao com duas leituras na mesma hora
 * (correcao do IEMA, reenvio) valeria por duas.
 *
 * @param hora     inicio da janela
 * @param estacoes leitura de cada estacao na hora (a mais alta, se houver duas)
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record PanoramaRegional(LocalDateTime hora, Map<Integer, LeituraResumo> estacoes) {

    public PanoramaRegional {
        estacoes = estacoes == null ? Map.of() : Map.copyOf(estacoes);
    }

    public static PanoramaRegional vazio() {
        return new PanoramaRegional(null, Map.of());
    }

    /** Agregador da janela. */
    public PanoramaRegional registrar(Medicao m) {
        Map<Integer, LeituraResumo> novas = new TreeMap<>(estacoes);
        novas.merge(m.idEstacao(), LeituraResumo.de(m), (a, b) -> a.iqar() >= b.iqar() ? a : b);
        return new PanoramaRegional(hora, novas);
    }

    public PanoramaRegional naHora(LocalDateTime inicioDaJanela) {
        return new PanoramaRegional(inicioDaJanela, estacoes);
    }

    @JsonIgnore
    public List<LeituraResumo> emEpisodio() {
        return estacoes.values().stream()
                .filter(LeituraResumo::emEpisodio)
                .sorted(Comparator.comparingDouble(LeituraResumo::iqar).reversed())
                .toList();
    }

    /** A regra da F7: absoluta E proporcional. */
    public boolean ehRegional(int minimo) {
        int ruins = emEpisodio().size();
        return ruins >= minimo && 2 * ruins >= estacoes.size();
    }

    /** ALTA com 5 estacoes ou mais, ou com qualquer uma em Ruim ou pior. */
    @JsonIgnore
    public Alerta.Severidade severidade() {
        List<LeituraResumo> ruins = emEpisodio();
        boolean algumaRuim = ruins.stream().anyMatch(l -> l.faixa().exigeAtencaoAlta());
        return ruins.size() >= 5 || algumaRuim ? Alerta.Severidade.ALTA : Alerta.Severidade.MEDIA;
    }

    /** Alerta da hora, com o clima se ele existir (enriquecimento, decisao 9). */
    public Alerta alerta(CondicaoClima clima) {
        List<LeituraResumo> ruins = emEpisodio();
        LeituraResumo pior = ruins.get(0);
        String municipios = ruins.stream().map(LeituraResumo::municipio).distinct().sorted()
                .collect(Collectors.joining(", "));
        String nomes = ruins.stream().map(LeituraResumo::localizacao).collect(Collectors.joining(", "));
        String condicao = clima == null ? ""
                : " Condicao: vento %s %.1f km/h, %s.".formatted(clima.direcaoCardeal(), clima.ventoVelocidade(),
                clima.precipitacao() > 0 ? "chuva de %.1f mm".formatted(clima.precipitacao()) : "sem chuva");

        String mensagem = ("Episodio regional as %s: %d de %d estacoes operando em Moderada ou pior (%s). "
                + "Pior: %s, %s (%.1f). Municipios: %s.%s")
                .formatted(hora.toLocalTime(), ruins.size(), estacoes.size(), nomes,
                        pior.localizacao(), pior.faixa().rotulo(), pior.iqar(), municipios, condicao);

        return new Alerta(
                Alerta.Tipo.F7_EPISODIO_REGIONAL,
                severidade(),
                pior.idEstacao(),
                "Grande Vitoria (%d estacoes)".formatted(ruins.size()),
                municipios,
                pior.poluente(),
                pior.iqar(),
                Faixa.doIqar(pior.iqar()).rotulo(),
                mensagem,
                Instant.now())
                .envolvendo(ruins.stream().map(LeituraResumo::idEstacao).sorted().toList(), null);
    }
}
