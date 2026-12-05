package br.ufes.soe.ar.streams.estagnacao;

import br.ufes.soe.ar.modelo.CondicaoClima;
import br.ufes.soe.ar.modelo.Medicao;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Resultado do join da F4: a medicao de uma estacao junto com a condicao
 * meteorologica da mesma hora.
 *
 * <p>O join e um {@code leftJoin}, entao {@code clima} pode vir nulo quando a hora
 * ainda nao tem clima na KTable. A medicao segue mesmo assim: descarta-la abriria
 * um buraco na sequencia de horas e quebraria um episodio que esta acontecendo.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MedicaoComClima(Medicao medicao, CondicaoClima clima) {
}
