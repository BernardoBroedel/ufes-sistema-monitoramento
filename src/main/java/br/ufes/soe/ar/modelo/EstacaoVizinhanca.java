package br.ufes.soe.ar.modelo;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * Uma estacao e suas vizinhas, publicada em {@code ar.vizinhanca} (compactado,
 * chave = idEstacao) e lida pelas topologias F5 e F6 como GlobalKTable.
 *
 * @param idEstacao   estacao
 * @param localizacao bairro
 * @param municipio   municipio
 * @param latitude    latitude aproximada
 * @param longitude   longitude aproximada
 * @param vizinhas    ids das estacoes vizinhas
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record EstacaoVizinhanca(
        int idEstacao,
        String localizacao,
        String municipio,
        double latitude,
        double longitude,
        List<Integer> vizinhas
) {

    public EstacaoVizinhanca {
        vizinhas = vizinhas == null ? List.of() : List.copyOf(vizinhas);
    }
}
