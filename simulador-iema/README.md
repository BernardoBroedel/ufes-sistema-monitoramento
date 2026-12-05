# Simulador da API do IEMA

A API real do IEMA publica **uma leitura por estação por hora**. Numa apresentação de 20 minutos isso dá cerca de 3 eventos novos, e as janelas das situações de interesse (6 h na F4, 1 h na F7, sessões de 90 min na F5/F6) não chegam a fechar.

Este simulador responde **no mesmo formato** da API do IEMA e da Open-Meteo, mas com um **relógio virtual acelerado**: 1 hora simulada passa em 5 segundos reais. O sistema Java não percebe a diferença, só troca a URL base. Polling, deduplicação, tópicos, topologias e painel continuam iguais aos da produção.

> **Os dados são gerados, não são reais.** A linha de base imita o comportamento normal da rede (quase tudo na faixa Boa). Os episódios vêm de cenários roteirizados. Para dados reais acelerados, use o `ProdutorReplay`.

## Rodar

```bash
cd simulador-iema
py -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt      # Linux/macOS: .venv/bin/python
.venv/Scripts/python main.py
```

Ou com Docker, a partir da raiz do projeto: `docker compose --profile sim up -d`.

| Opção | Padrão | |
|---|---|---|
| `--segundos-por-hora` | 5 | Tempo real de 1 hora simulada |
| `--dias-atras` | 7 | Onde o relógio começa. 7 dias a 5 s/h passam em ~14 min |
| `--semente` | 42 | Mesma semente, mesmos dados |
| `--agenda` | ver abaixo | Cenários automáticos, `nome@horas-depois-do-início`. Use `--agenda ""` para desligar |
| `--porta` | 8000 | A 8080 é o painel e a 8081, o Kafka UI |

## Ligar o sistema Java no simulador

Basta sobrescrever as URLs na linha de comando, sem recompilar:

```bash
SIM="-Diema.base.url=http://localhost:8000/api/mapa -Dclima.base.url=http://localhost:8000/v1/forecast"
java $SIM -Diema.intervalo.segundos=1 -Diema.dedup.arquivo=saida/.dedup-sim \
     -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorIema
java $SIM -Dclima.intervalo.segundos=1 \
     -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorClima
```

- **O clima também precisa vir do simulador.** Senão a medição está na hora simulada e o clima na hora de agora, e o join por hora da F4 nunca encontra par.
- **Use um arquivo de dedup separado** (`saida/.dedup-sim`), para não misturar com o do IEMA real.
- Ao **reiniciar** o simulador com a mesma semente, os dados se repetem e o dedup os descarta. Apague `saida/.dedup-sim` antes.
- Não misture simulador e IEMA real no mesmo tópico: as horas se cruzam. Para começar limpo, rode `docker compose down -v && docker compose up -d`.

## Rotas

| Rota | O que faz |
|---|---|
| `GET /api/mapa` | Snapshot das 14 estações (8 RGV + 6 SUL), formato do IEMA |
| `GET /api/mapa/{id}` | ~48 h de série por poluente, formato do IEMA (usado pelo `ProdutorReplay`) |
| `GET /v1/forecast?current=...` / `?hourly=...&past_days=N` | Clima, formato da Open-Meteo |
| `GET /sim/estado` | Hora virtual, velocidade, agenda, estações offline |
| `GET /sim/cenarios` | Cenários disponíveis |
| `POST /sim/cenario/{nome}` | Dispara um cenário a partir da próxima hora |
| `POST /sim/estacao/{id}/offline?horas=4` | Derruba uma estação |
| `POST /sim/velocidade?segundos_por_hora=2` | Acelera ou desacelera |
| `POST /sim/pausa` e `/sim/retomar` | Congela o relógio |
| `POST /sim/reiniciar` | Volta ao início |

O Swagger em **http://localhost:8000/docs** permite disparar tudo isso pelo navegador, na frente da turma.

## Relógio virtual

- Começa em `agora − 7 dias` e corre até alcançar o presente. Dali em diante acompanha o relógio real, como a API de verdade.
- Fica sempre no passado de propósito. O produtor descarta timestamps no futuro, e a retenção do Kafka é medida pelo timestamp do registro.
- Uma leitura por hora simulada, como o IEMA, para que as regras de F1 a F7 continuem calibradas em horas.

## Cenários

Ficam em `cenarios/*.json`, com intervalos de horas relativos ao início do cenário (formato descrito em `cenarios.py`).

| Cenário | O que faz | Dispara |
|---|---|---|
| `subida-rapida` | +15 pontos em 3 h em Jardim Camburi | F1 |
| `estagnacao` | Calmaria sem chuva e 10 h com IQAr acima de 40 na Enseada do Suá | F4, e também F1 e F2 |
| `estacao-offline` | Vila Capixaba 4 h fora do ar | F3 |
| `mudanca-faixa` | Enseada do Suá: Boa → Moderada → Ruim, com brisa forte | F2 |
| `pluma` | Episódio começa em Jardim Camburi, chega à Enseada do Suá 2 h depois e a Vitória-Centro 4 h depois, com brisa de NE | F5 (2 alertas, OVERLAPS) |
| `lacuna-critica` | Jardim Camburi 14 h fora do ar enquanto a vizinha Enseada do Suá tem um episódio | F6 (ao vivo e confirmação, CONTAINS), F3 |
| `episodio-regional` | Cinco estações de Serra e Vitória pioram juntas por 3 h sob calmaria | F7 (um alerta por hora) |

**Agenda padrão** (sem sobreposição entre cenários):

```
subida-rapida@2, estagnacao@10, estacao-offline@26, mudanca-faixa@32,
pluma@46, lacuna-critica@60, episodio-regional@80
```

A 5 s por hora, de F1 a F7 aparecem em cerca de 7 minutos: F1 em ~20 s, F4 em ~1,3 min, F3 em ~2,4 min, F2 em ~2,8 min, F5 em ~4,7 min, F6 em ~5,9 min e F7 em ~6,8 min. Cada alerta sai quando a janela da situação fecha, algumas horas simuladas depois do cenário.

> **Verificado de ponta a ponta, sem Kafka:** o histórico do simulador, lido pelos clientes Java e passado pelas cinco topologias (F4, intervalos, F5, F6, F7) no `TopologyTestDriver`, gerou exatamente os alertas esperados: 2 de F5, 2 de F6 e 3 de F7, sem nenhum alerta espúrio da linha de base.

## Linha de base

Por estação, o IQAr é a soma de:
- nível base × perfil diurno (picos às 8 h e às 18 h) × efeito do clima (vento dilui, chuva lava, calmaria acumula);
- ruído AR(1), autocorrelacionado.

O clima tem brisa de NE à tarde, vento fraco de NW à noite e chuva em cerca de 1 dia a cada 7.

A calibração é contra a F1. Sem cenário nenhum, saem de 13 a 28 alertas de F1 em 48 h nas 8 estações, conforme a semente. Nas 48 h reais usadas na calibração da etapa 1 foram 12.

## Testes

```bash
.venv/Scripts/python -m pip install -r requirements-dev.txt
.venv/Scripts/python -m pytest
```

Os testes cobrem:
- o contrato HTTP (campos e formatos exatos que o `ClienteIema` e o `ClienteOpenMeteo` leem);
- o relógio;
- o determinismo;
- o realismo da linha de base;
- se cada cenário satisfaz a regra da situação que deve disparar.
