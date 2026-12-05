package br.ufes.soe.ar.streams.vizinhanca;

import br.ufes.soe.ar.modelo.EstacaoVizinhanca;
import br.ufes.soe.ar.modelo.IntervaloEstacao;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Um intervalo junto com os dados da estacao vindos da GlobalKTable de vizinhanca
 * (coordenadas e lista de vizinhas). E o que viaja na chave de um par de
 * vizinhas.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record IntervaloVizinho(IntervaloEstacao intervalo, EstacaoVizinhanca estacao) {
}
