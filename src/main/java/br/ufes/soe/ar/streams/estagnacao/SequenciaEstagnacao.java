package br.ufes.soe.ar.streams.estagnacao;

import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.EventoEstagnacao;
import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Estado da F4 para UMA estacao: o valor guardado no state store do
 * {@code aggregate}.
 *
 * <p>E uma pequena maquina de estados. A cada medicao, o agregador chama
 * {@link #registrar} e recebe um estado novo (o registro e imutavel, como os
 * valores de uma KTable). Ela resolve tres coisas de uma vez:
 * <ul>
 *   <li><b>horas consecutivas</b>: so entram horas acima do limite e sem buraco
 *       entre elas. Uma hora no limite ou abaixo dele zera a sequencia, e uma hora
 *       faltando faz a sequencia recomecar;</li>
 *   <li><b>um evento por episodio</b>: depois de anunciado, o episodio so pode
 *       ser anunciado de novo quando o IQAr voltar ao limite ou abaixo dele;</li>
 *   <li><b>repeticoes</b>: leitura repetida ou fora de ordem e ignorada, e um salto
 *       grande para tras (o replay recomecando) reinicia o estado.</li>
 * </ul>
 *
 * <p>O campo {@link #evento} so vem preenchido na atualizacao que confirmou o
 * episodio. A topologia filtra por ele para publicar o evento derivado uma unica
 * vez. Na atualizacao seguinte ele volta a ser nulo.
 *
 * @param idEstacao     estacao a que este estado pertence
 * @param localizacao   bairro da estacao, para o evento derivado
 * @param municipio     municipio da estacao
 * @param horas         horas consecutivas acima do limite, da mais antiga para a
 *                      mais nova; guarda no maximo {@code regra.horas()}
 * @param ultimaLeitura carimbo da ultima medicao aceita, para descartar repetidas
 * @param ultimoClima   ultima condicao meteorologica vista, usada quando a hora
 *                      da medicao ainda nao tem clima na KTable
 * @param anunciado     true depois que o episodio atual ja gerou evento
 * @param evento        evento derivado confirmado nesta atualizacao, ou nulo
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record SequenciaEstagnacao(
        int idEstacao,
        String localizacao,
        String municipio,
        List<Hora> horas,
        LocalDateTime ultimaLeitura,
        CondicaoClima ultimoClima,
        boolean anunciado,
        EventoEstagnacao evento
) {

    /** Uma hora da sequencia, com o clima que valeu para ela (nulo se nenhum). */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Hora(
            LocalDateTime dataHora,
            double iqar,
            String poluente,
            Double vento,
            Integer ventoDirecao,
            Double chuva
    ) {
    }

    /** Leituras com ate este espacamento ainda contam como horas consecutivas. */
    private static final Duration MAIOR_INTERVALO_CONSECUTIVO = Duration.ofMinutes(90);

    public SequenciaEstagnacao {
        horas = horas == null ? List.of() : List.copyOf(horas);
    }

    /** Inicializador do {@code aggregate}. */
    public static SequenciaEstagnacao vazia() {
        return new SequenciaEstagnacao(0, null, null, List.of(), null, null, false, null);
    }

    /** Agregador: devolve o estado depois de considerar mais uma medicao. */
    public SequenciaEstagnacao registrar(MedicaoComClima entrada, RegraEstagnacao regra) {
        Medicao m = entrada.medicao();
        LocalDateTime t = m.dataHoraMedicao();
        SequenciaEstagnacao base = this;

        if (ultimaLeitura != null && !t.isAfter(ultimaLeitura)) {
            long horasAtras = Duration.between(t, ultimaLeitura).toHours();
            if (horasAtras <= regra.horas()) {
                // Repetida ou levemente fora de ordem (entrega "pelo menos uma
                // vez", republicacao do produtor): nada muda, nada e publicado.
                return comEvento(null);
            }
            // Salto grande para tras: o replay comecou a reproduzir o historico.
            // Manter o estado faria o replay inteiro ser descartado como repetido.
            base = vazia();
        }

        CondicaoClima clima = climaDaHora(entrada.clima(), base.ultimoClima, t, regra);
        CondicaoClima ultimo = maisRecente(entrada.clima(), base.ultimoClima);

        // No limite ou abaixo dele: o episodio acabou (ou nem comecou). A estacao
        // volta a poder gerar um novo evento no futuro.
        if (m.iqar() <= regra.iqarMinimo()) {
            return new SequenciaEstagnacao(m.idEstacao(), m.localizacao(), m.municipio(),
                    List.of(), t, ultimo, false, null);
        }

        List<Hora> novas = new ArrayList<>();
        boolean consecutiva = base.ultimaLeitura != null
                && Duration.between(base.ultimaLeitura, t).compareTo(MAIOR_INTERVALO_CONSECUTIVO) <= 0;
        if (consecutiva) {
            novas.addAll(base.horas);
        }
        novas.add(new Hora(t, m.iqar(), m.poluenteCritico(),
                clima == null ? null : clima.ventoVelocidade(),
                clima == null ? null : clima.ventoDirecao(),
                clima == null ? null : clima.precipitacao()));
        while (novas.size() > regra.horas()) {
            novas.remove(0);
        }

        EventoEstagnacao confirmado = base.anunciado ? null : avaliar(m, novas, regra);
        return new SequenciaEstagnacao(m.idEstacao(), m.localizacao(), m.municipio(),
                novas, t, ultimo, base.anunciado || confirmado != null, confirmado);
    }

    /**
     * Confirma o episodio se a janela esta completa e o clima permite acumulo:
     * vento medio fraco e nenhuma chuva. Sem clima em alguma hora, nao afirma nada.
     */
    private static EventoEstagnacao avaliar(Medicao atual, List<Hora> janela, RegraEstagnacao regra) {
        if (janela.size() < regra.horas()) {
            return null;
        }
        if (janela.stream().anyMatch(h -> h.vento() == null || h.chuva() == null)) {
            return null;
        }
        double ventoMedio = janela.stream().mapToDouble(Hora::vento).average().orElse(Double.MAX_VALUE);
        double chuvaTotal = janela.stream().mapToDouble(Hora::chuva).sum();
        if (ventoMedio >= regra.ventoMaximo() || chuvaTotal > regra.chuvaMaxima()) {
            return null;
        }

        return new EventoEstagnacao(
                EventoEstagnacao.TIPO,
                atual.idEstacao(),
                atual.localizacao(),
                atual.municipio(),
                janela.get(0).dataHora(),
                atual.dataHoraMedicao(),
                janela.size(),
                janela.stream().mapToDouble(Hora::iqar).min().orElse(0),
                janela.stream().mapToDouble(Hora::iqar).max().orElse(0),
                atual.poluenteCritico(),
                ventoMedio,
                direcaoPredominante(janela),
                chuvaTotal,
                Instant.now());
    }

    /**
     * Clima que vale para a hora {@code t}: o da propria hora, vindo do join, ou a
     * ultima condicao conhecida, se ela ainda estiver dentro da validade. E o
     * mesmo criterio do correlacionador da etapa 1 ("a condicao vigente nesta
     * hora"), mas limitado no tempo.
     */
    private static CondicaoClima climaDaHora(CondicaoClima doJoin, CondicaoClima anterior,
                                             LocalDateTime t, RegraEstagnacao regra) {
        if (doJoin != null) {
            return doJoin;
        }
        if (anterior == null || anterior.dataHora() == null) {
            return null;
        }
        Duration idade = Duration.between(anterior.dataHora(), t).abs();
        return idade.compareTo(Duration.ofHours(regra.climaValidadeHoras())) <= 0 ? anterior : null;
    }

    private static CondicaoClima maisRecente(CondicaoClima a, CondicaoClima b) {
        if (a == null || a.dataHora() == null) {
            return b;
        }
        if (b == null || b.dataHora() == null) {
            return a;
        }
        return a.dataHora().isAfter(b.dataHora()) ? a : b;
    }

    private static String direcaoPredominante(List<Hora> janela) {
        return janela.stream()
                .map(Hora::ventoDirecao)
                .filter(Objects::nonNull)
                .map(CondicaoClima::cardeal)
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()))
                .entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("--");
    }

    private SequenciaEstagnacao comEvento(EventoEstagnacao e) {
        return new SequenciaEstagnacao(idEstacao, localizacao, municipio, horas,
                ultimaLeitura, ultimoClima, anunciado, e);
    }
}
