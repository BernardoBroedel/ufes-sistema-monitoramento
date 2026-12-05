# Monitoramento da Qualidade do Ar da Grande Vitória

Sistema de monitoramento orientado a eventos sobre Apache Kafka, alimentado pela
API pública de qualidade do ar do **IEMA-ES** e pelo **Open-Meteo**.

O projeto tem duas partes, com o mesmo domínio, as mesmas fontes e o mesmo cluster:

- **Parte 1 (Trabalho 1):** produtores, consumidores e um evento derivado. Três
  situações sobre eventos primitivos (F1 a F3) e uma situação complexa (F4).
- **Parte 2 (Trabalho 2):** análises de CEP com **Kafka Streams**. A F4 foi reescrita
  como topologia, e três situações novas (F5 a F7) trabalham com intervalos de tempo,
  **álgebra de Allen** e janelas temporais. Inclui um **simulador** da API do IEMA e um
  **mapa** no painel.

## Trabalho 2 em resumo

| O que o enunciado pede | Como atendemos |
|---|---|
| Implementar o evento composto da etapa 1 com Kafka Streams | F4 (`EstagnacaoStreams`): `map` + `leftJoin` com a KTable de clima (padrão do Lab2) + `aggregate` por estação. Substitui o antigo `CorrelacionadorEstagnacao` |
| Três novas situações de interesse com topologias Streams | F5 propagação de pluma, F6 lacuna crítica de monitoramento, F7 episódio regional |
| Álgebra de Allen em pelo menos uma situação | Em duas: F5 (`precede`) e F6 (`seCruzam`, que também define a severidade). Pacote `allen/`, com as 13 relações |
| Operações stateless e stateful: filtros, maps, joins, agregações, janelas | Ver [Operadores da DSL](#operadores-da-dsl): stream-table, stream-stream e stream-GlobalKTable; tumbling, session e join windows; `aggregate`, `reduce`, KTable com subtractor |
| Arquitetura web com front-end amigável | Painel do `Notificador` (porta 8080) com mapa Leaflet: estações por faixa, seta da pluma (F5), estação muda (F6) e área do episódio regional (F7) |
| Criatividade | Simulador da API do IEMA e da Open-Meteo com relógio acelerado e cenários que disparam F1 a F7 em ~7 min |

## Como funciona

O sistema acompanha continuamente a qualidade do ar de oito estações da Grande
Vitória. Ele coleta leituras de duas APIs públicas e publica cada leitura como um
**evento primitivo** no Kafka. A partir daí, duas famílias de componentes vigiam o
fluxo e emitem alertas quando reconhecem uma **situação de interesse**:

- **Consumidores da Parte 1** (F1 a F3), escritos à mão sobre `KafkaConsumer`.
- **Aplicações Kafka Streams da Parte 2** (F4 a F7). Cada uma é uma topologia com o
  seu `application.id`, estado em state stores (RocksDB + changelog no cluster) e
  processamento exactly-once.

A F4 **infere** um episódio que nenhuma leitura isolada revelaria e o devolve ao
Kafka como **evento derivado**. A `IntervalosStreams` transforma as leituras (pontos)
em **intervalos** (episódios e períodos offline), que a F5 e a F6 comparam com a
álgebra de Allen. A F7 olha a rede inteira numa janela de uma hora.

### O fluxo

```
FONTES                        PRODUTORES                       TÓPICOS  (Kafka: 3 brokers, KRaft, replicação 3)

API IEMA ou simulador    ───► ProdutorIema   (5 min, dedup) ───► ar.medicoes      (3 partições, chave = estação)
Open-Meteo ou simulador  ───► ProdutorClima  (15 min)       ───► clima.condicoes  (1 partição)
                                                                       │
          ┌────────────────────────────────────────────────────────────┘
          │  ar.medicoes (e clima.condicoes, na F4)
          │
          ├─► F1 DetectorSubida · F2 DetectorFaixa · F3 DetectorSensor   consumers, Parte 1 ──────────┐
          │                                                                                          │
          ├─► F4 EstagnacaoStreams ──► ar.eventos-derivados ──► AlertaEstagnacao ─────────────────────┤
          │        └──► clima.por-hora   (clima para F5 e F7)                                         │
          │                                                                                          │
          ├─► IntervalosStreams ──► ar.intervalos ──┬──► F5 PlumaStreams   (Allen) ───────────────────┤
          │                                         └──► F6 LacunaStreams  (Allen) ───────────────────┤
          │                                                                                          │
          └─► F7 RegionalStreams  (janela de 1 h) ───────────────────────────────────────────────────┤
                   └──► ar.regiao-agora   (quem está ruim agora)                                     │
                                                                                                     ▼
                                                   saida/alertas.csv ◄──── Notificador ◄──── ar.alertas
                                                   painel e mapa     ◄────┘
                                                   http://localhost:8080
```

Dados de apoio, lidos como tabela pelas topologias:
- `clima.por-hora`: o clima com chave = hora cheia, publicado pela F4. É KTable na F4
  e GlobalKTable na F5 e na F7.
- `ar.vizinhanca`: os 7 pares de estações vizinhas, publicados pela F5 e pela F6 ao
  subir. GlobalKTable nas duas.

### De quanto em quanto tempo

| Etapa | Frequência | Por quê |
|---|---|---|
| Estação do IEMA publica | **1× por hora** | é o teto real do sistema; não controlamos |
| Open-Meteo publica | **a cada 15 min** | — |
| `ProdutorIema` consulta | **5 min** | reduz a latência de detecção |
| `ProdutorClima` consulta | **15 min** | acompanha a fonte |
| Detectores da Parte 1 fazem `poll` | **1 s** | tempo máximo de espera, não de reação |
| Topologias Streams fazem commit | **100 ms** | com cache das KTables zerado, a saída aparece na hora |
| Painel busca `/api/estado` | **5 s** | — |

O `ProdutorIema` consulta 12× por hora um dado que muda 1× por hora. É de propósito:
assim a leitura das 14h, publicada por volta das 14h02, é detectada em no máximo
cinco minutos, e não na hora seguinte. O custo seriam onze eventos repetidos por
hora por estação — é o que o registro de deduplicação evita, publicando apenas
quando o par `(idEstacao, dataHoraMedicao)` é inédito.

### Latência de ponta a ponta

```
estação mede            14:00
IEMA publica na API     ~14:02
ProdutorIema detecta    até 5 min depois        ← quase toda a espera está aqui
Kafka entrega           milissegundos
detector avalia         milissegundos
painel mostra           até 5 s depois
```

Na prática, **2 a 7 minutos** entre a medição existir na API e o alerta das
situações da Parte 1 aparecer na tela.

As situações com janela esperam a janela fechar, pelo **tempo do evento**: a F7 da
hora das 14h sai quando chega a leitura das 16h (janela de 1 h + grace de 1 h), e a
F5 sai quando os dois episódios fecham (gap de 90 min + grace de 1 h). No simulador,
a 5 s por hora simulada, isso dá alguns segundos.

### As APIs

Ambas são públicas, sem chave e sem cadastro. Abrem direto no navegador.

| | Endpoint |
|---|---|
| Snapshot das estações | `https://qualidadedoarapi.es.gov.br/api/mapa` |
| Histórico de ~48h de uma estação | `https://qualidadedoarapi.es.gov.br/api/mapa/{id}` |
| Vento e chuva | `https://api.open-meteo.com/v1/forecast?latitude=-20.3155&longitude=-40.3128&current=precipitation,wind_speed_10m,wind_direction_10m` |

As oito estações da Grande Vitória:

| Id | Estação | Município | Id | Estação | Município |
|---|---|---|---|---|---|
| 1 | Laranjeiras | Serra | 5 | Vitória - Centro | Vitória |
| 2 | Carapina | Serra | 6 | Vila Velha - IBES | Vila Velha |
| 3 | Jardim Camburi | Vitória | 8 | Vila Capixaba | Cariacica |
| 4 | Enseada do Suá | Vitória | 9 | Cidade Continental | Serra |

A API expõe 14 estações no total; as outras seis pertencem à rede de Anchieta e
Guarapari e são filtradas na coleta.

Vizinhança usada pela F5 e pela F6 (7 pares, de NE para SW, seguindo a brisa do mar):

```
Laranjeiras ─ Carapina ─ Jardim Camburi ─ Enseada do Suá ─ Vitória-Centro ─┬─ IBES (Vila Velha)
     │                                                                     └─ Vila Capixaba (Cariacica)
Cidade Continental
```

> Todos os intervalos e limiares estão em `src/main/resources/config.properties` e
> podem ser mudados sem recompilar, com `-Dchave=valor`. Por exemplo, para acelerar a
> coleta numa demonstração ao vivo:
> ```bash
> java -Diema.intervalo.segundos=60 -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorIema
> ```

## Pré-requisitos

| | Versão | Observação |
|---|---|---|
| JDK | 21 (Temurin) | exigido pelo Kafka 4.x |
| Maven | 3.9+ | Kafka 4.3.0 (`kafka-clients` e `kafka-streams`), como nos labs |
| Docker Desktop | — | sobe o cluster Kafka |
| Python | 3 | só para o simulador (`simulador-iema/`) |

## 1. Subir o cluster

Três brokers em KRaft, com as portas do Lab1 (9092/9094/9096 para brokers,
9093/9095/9097 para controllers). Os oito tópicos são criados automaticamente.

```bash
docker compose up -d
docker compose ps
```

Painel do cluster (tópicos, partições, offsets, consumer groups e os tópicos internos
do Streams): **http://localhost:8081**

## 2. Compilar e testar

```bash
mvn package       # gera target/monitoramento-ar.jar com as dependências embutidas
mvn test          # 88 testes, sem cluster
```

As topologias são testadas no `TopologyTestDriver`, que roda a topologia em memória e
controla o tempo do evento. A álgebra de Allen tem um teste por relação e as
propriedades verificadas em todos os 225 pares de uma grade de intervalos.

O simulador tem os próprios testes (32, em pytest): ver
[`simulador-iema/README.md`](simulador-iema/README.md).

## 3. Executar

Cada componente é um `main` independente, rodando em seu próprio terminal. A ordem
recomendada: notificador, detectores e topologias primeiro; produtores por último.
Espere as topologias mostrarem `REBALANCING -> RUNNING` antes de ligar os produtores.

```bash
J="java -cp target/monitoramento-ar.jar"

# Notificador: grava o CSV e serve o painel web
$J br.ufes.soe.ar.consumidor.Notificador

# Parte 1: detectores (consumidores)
$J br.ufes.soe.ar.consumidor.DetectorSubida        # F1
$J br.ufes.soe.ar.consumidor.DetectorFaixa         # F2
$J br.ufes.soe.ar.consumidor.DetectorSensor        # F3

# F4: o evento derivado (topologia Kafka Streams) e o consumidor que o transforma em alerta.
# A F4 também publica clima.por-hora, usado por F5 e F7.
$J br.ufes.soe.ar.streams.estagnacao.EstagnacaoStreams
$J br.ufes.soe.ar.consumidor.AlertaEstagnacao

# F5 a F7. IntervalosStreams monta os intervalos (episódios e períodos offline)
# que F5 e F6 comparam com a álgebra de Allen.
$J br.ufes.soe.ar.streams.intervalos.IntervalosStreams
$J br.ufes.soe.ar.streams.pluma.PlumaStreams       # F5
$J br.ufes.soe.ar.streams.lacuna.LacunaStreams     # F6
$J br.ufes.soe.ar.streams.regional.RegionalStreams # F7

# Produtores
$J br.ufes.soe.ar.produtor.ProdutorIema
$J br.ufes.soe.ar.produtor.ProdutorClima
```

**Dependências entre as topologias:** a F5 e a F7 só têm clima com a F4 rodando
(ela publica `clima.por-hora`), e a F5 e a F6 só têm intervalos com a
`IntervalosStreams` rodando. Cada topologia imprime o próprio `topology.describe()`
ao subir.

Com o notificador de pé:

| | |
|---|---|
| Painel do projeto | **http://localhost:8080** |
| Estado em JSON | http://localhost:8080/api/estado |
| Planilha de alertas | `saida/alertas.csv` |

O painel tem um **mapa da rede** (Leaflet + OpenStreetMap, sem chave de API):
- estações coloridas pela faixa do IQAr, em cinza quando estão mudas;
- a seta da pluma (F5) com a relação de Allen;
- o anel pulsando na estação muda (F6), com a ligação para o episódio da vizinha;
- a área do episódio regional (F7).

Uma lista ao lado mostra as situações emitidas na janela escolhida (10 min a 24 h).
Sem internet, o mapa base não carrega e o painel desenha um esquema SVG das
estações com as mesmas situações.

Estação "muda" e atraso são medidos contra o **tempo da rede** (a medição mais
recente entre todas as estações), como na F3, e não contra o relógio. Por isso o
painel também funciona com o replay e com o simulador, cujos dados são de dias atrás.

No Windows, acrescente `-Dstdout.encoding=UTF-8` para os acentos saírem corretos no
console. Os dados gravados no Kafka já são UTF-8 — o problema é só a página de código
do terminal.

### Reprocessar do início

Por padrão cada detector guarda seu offset e continua de onde parou. Para reprocessar
o tópico inteiro, use um consumer group novo:

```bash
java -Dgrupo.novo=1 -cp target/monitoramento-ar.jar br.ufes.soe.ar.consumidor.DetectorSubida
```

Nas topologias Kafka Streams o equivalente é `-Dapp.novo=1`, que cria um
`application.id` novo (consumer group, tópicos internos e estado local do zero):

```bash
java -Dapp.novo=1 -cp target/monitoramento-ar.jar br.ufes.soe.ar.streams.estagnacao.EstagnacaoStreams
```

### Replay para a apresentação

Reproduz as ~48h de histórico real em escala acelerada. Sem isso, uma demonstração de
vinte minutos não veria alerta nenhum: as estações reportam uma vez por hora e quase
sempre estão na faixa "Boa".

```bash
# estações 3 e 4, cada hora real vira 300 ms
java -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorReplay 3,4 300

# todas as estações, 1 hora = 1 segundo
java -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorReplay todas 1000
```

### Simulador da API do IEMA (dados gerados, tempo acelerado)

O replay se limita às ~48 h reais e aos episódios que de fato aconteceram. Para ter
volume contínuo e situações sob demanda, o `simulador-iema/` (Python, FastAPI) responde
no mesmo formato do IEMA e da Open-Meteo com um relógio virtual: **1 hora simulada = 5 s**.
O relógio começa 7 dias atrás e para no presente. Os produtores só trocam a URL:

```bash
cd simulador-iema && py -m venv .venv && .venv/Scripts/python -m pip install -r requirements.txt
.venv/Scripts/python main.py        # ou: docker compose --profile sim up -d

SIM="-Diema.base.url=http://localhost:8000/api/mapa -Dclima.base.url=http://localhost:8000/v1/forecast"
java $SIM -Diema.intervalo.segundos=1 -Diema.dedup.arquivo=saida/.dedup-sim -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorIema
java $SIM -Dclima.intervalo.segundos=1 -cp target/monitoramento-ar.jar br.ufes.soe.ar.produtor.ProdutorClima
```

A agenda padrão dispara um cenário para cada situação, de F1 a F7, em cerca de
7 minutos: `subida-rapida` (F1), `estagnacao` (F4), `estacao-offline` (F3),
`mudanca-faixa` (F2), `pluma` (F5), `lacuna-critica` (F6) e `episodio-regional` (F7).
Também dá para disparar um cenário ao vivo com `POST /sim/cenario/{nome}` (Swagger em
http://localhost:8000/docs). Detalhes em [`simulador-iema/README.md`](simulador-iema/README.md).

Para reiniciar o simulador do zero, apague `saida/.dedup-sim`; senão o produtor
descarta as leituras repetidas.

> **Recomendado:** rode o replay ou o simulador num tópico limpo. Misturar leituras ao
> vivo (de hoje) com histórico (de dias atrás) no mesmo tópico cria uma linha do tempo
> que anda para trás. Os detectores lidam com isso — detectam o salto e reiniciam a
> série — mas a leitura do log fica bem mais clara sem a mistura:
>
> ```bash
> docker compose down -v && docker compose up -d
> ```

## Situações de interesse

A Parte 1 pedia no mínimo **três situações sobre eventos primitivos** mais **uma
situação complexa com evento derivado**, com o exemplo das câmaras de vacina (um alerta
antecipado e um evento por persistência). A Parte 2 pede o evento composto em Kafka
Streams e **mais três situações**, pelo menos uma com álgebra de Allen.

| | Situação | Tipo | Componente |
|---|---|---|---|
| **F1** | Piora acelerada | primitivo | `DetectorSubida` (consumer) |
| **F2** | Ultrapassagem de faixa | primitivo | `DetectorFaixa` (consumer) |
| **F3** | Estação fora de operação | primitivo | `DetectorSensor` (consumer) |
| **F4** | Episódio de estagnação | **derivado** | `EstagnacaoStreams` (Kafka Streams) + `AlertaEstagnacao` |
| **F5** | Propagação de pluma entre vizinhas | composto, **Allen** | `IntervalosStreams` + `PlumaStreams` |
| **F6** | Lacuna crítica de monitoramento | composto, **Allen** | `IntervalosStreams` + `LacunaStreams` |
| **F7** | Episódio regional simultâneo | composto, janela | `RegionalStreams` |

F1 a F3 continuaram como consumidores da Parte 1, para concentrar o esforço nas
situações novas.

### F1 — Piora acelerada da qualidade do ar

> Caso o IQAr de uma estação **suba mais de 3 pontos em 3 horas**, o sistema deve
> notificar os gestores ambientais informando a estação, o poluente crítico, o valor
> atual e a variação observada.

**Ação:** alerta de severidade MÉDIA em `ar.alertas`.

Mede tendência, não nível. Cada estação tem uma linha de base própria — a mediana vai
de 3,4 em Laranjeiras a 53,3 na Enseada do Suá — então um limiar absoluto baixo
dispararia sem parar numa e nunca na outra. A subida rápida é comparável entre todas.

### F2 — Ultrapassagem da faixa de qualidade

> Caso o IQAr de uma estação **ultrapasse 40 e mude de faixa**, o sistema deve emitir
> alerta à população da região com a nova faixa e a recomendação de saúde
> correspondente.

**Ação:** alerta em `ar.alertas`; severidade ALTA a partir da faixa "Ruim".

A classificação vem do campo `Faixa` que a própria API do IEMA devolve, e não de uma
reimplementação da escala — assim o sistema acompanha sozinho qualquer revisão do
índice pelo órgão.

### F3 — Estação fora de operação

> Caso uma estação **deixe de reportar medições válidas por mais de 2 horas**, o
> sistema deve emitir alerta de manutenção e marcar a estação como indisponível, para
> que o silêncio não seja interpretado como ausência de poluição.

**Ação:** alerta de manutenção; a estação é marcada indisponível.

Não é uma situação hipotética: a estação RGV2 (Carapina) está fora do ar, devolvendo
`"Poluente": null` e a data sentinela `0001-01-01T00:00:00`. Repare na inversão em
relação às outras funcionalidades — aqui o que interessa é a **ausência** de
informação. Num sistema de monitoramento, tratar silêncio como "tudo bem" é o erro
mais perigoso que existe. A F6 leva esse argumento adiante.

### F4 — Episódio de estagnação atmosférica *(evento derivado, em Kafka Streams)*

> Caso o IQAr de uma estação **permaneça acima de 40 por 6 horas consecutivas, sob
> vento médio abaixo de 8 km/h e sem chuva**, o sistema deve inferir um episódio de
> estagnação atmosférica, publicar esse evento derivado no Kafka e recomendar
> restrição de atividades ao ar livre na região.

**Entradas:** `ar.medicoes` **e** `clima.condicoes`
**Ação:** publica `EPISODIO_ESTAGNACAO` em `ar.eventos-derivados`; o
`AlertaEstagnacao` lê esse tópico e emite alerta de severidade ALTA.

É aqui que o sistema **infere conhecimento**. Um IQAr de 55 às 3h da manhã é apenas um
número. O episódio só existe na conjunção de três coisas que vivem em eventos
diferentes: persistência temporal (seis horas seguidas acima do limite), condição
meteorológica que permite acúmulo (vento fraco) e ausência de remoção por chuva. O
evento derivado carrega essa síntese pronta, e quem o consome não precisa refazer o
raciocínio.

Na Parte 1 era um consumidor com duas threads e mapas em memória. Na Parte 2 é uma
topologia Kafka Streams; a regra e o evento derivado não mudaram (ver
[Evento derivado (F4)](#evento-derivado-f4)).

### Intervalos: a base de F5 e F6

As situações novas trabalham sobre **intervalos**, e não sobre leituras soltas. A
`IntervalosStreams` transforma as leituras em intervalos semiabertos `[início, fim)`
e os publica em `ar.intervalos`:
- **EPISÓDIO:** horas seguidas com IQAr acima de 40, montadas com **session window**
  (gap de 90 min, grace de 1 h). A leitura das 13h vale até as 14h, então episódios em
  horas seguidas se encostam (MEETS).
- **OFFLINE:** o buraco entre duas leituras válidas, maior que 2 h (9 h para a Cidade
  Continental, que reporta com até 8 h de atraso).

Nada é filtrado antes da sessão: cada leitura recebe a chave `id|episodio` ou
`id|normal` e tudo vai para uma partição. O `suppress` só enxerga o tempo passar pelos
registros que chegam a ele; com um filtro antes, num dia tranquilo o episódio nunca
fecharia.

A álgebra de Allen (`allen/`) compara esses intervalos: 13 relações exaustivas e
mutuamente exclusivas (6 básicas, 6 inversas e EQUALS).

### F5 — Propagação de pluma entre estações vizinhas *(Allen)*

> Caso o episódio de uma estação A **preceda** o episódio de uma estação vizinha B
> (BEFORE com folga de até 3 h, MEETS ou OVERLAPS) e o vento, na hora em que o episódio
> chega a B, **sopre de A para B** (±45°), o sistema deve alertar que a poluição está
> chegando de A.

**Ação:** alerta em `ar.alertas` com origem, destino, relação de Allen e defasagem;
ALTA se B chega a "Ruim".

Nenhuma estação sozinha mostra isso: é a sequência no espaço e no tempo, mais o vento,
que caracteriza o deslocamento. Pioras simultâneas (EQUALS, STARTS) não contam: são
caso de F7. Os episódios são pareados com a vizinhança (GlobalKTable `ar.vizinhanca`)
e juntados num self-join stream-stream (janela de 24 h); o par sai nas duas ordens,
mas só uma "precede", então o alerta sai uma vez e já orientado.

### F6 — Lacuna crítica de monitoramento *(Allen)*

> Caso o período **offline** de uma estação **cruze** um episódio de poluição numa
> estação vizinha, o sistema deve alertar que a poluição provavelmente passa por uma
> região sem medição.

**Ação:** alerta em `ar.alertas`. A relação de Allen define a severidade: CONTAINS,
EQUALS, STARTED_BY e FINISHED_BY dão **ALTA** (o episódio inteiro ficou sem
cobertura); as demais que se cruzam dão **MÉDIA**. BEFORE e MEETS não são lacuna.

Estação offline quase não gera evento, por isso há dois gatilhos, juntados com `merge`:
- **ao vivo:** quando o episódio da vizinha fecha, uma KTable com a última leitura de
  cada estação (`reduce`) diz se a estação ainda está muda;
- **retroativo:** quando a estação volta, o intervalo offline é juntado com o episódio
  (join stream-stream de 24 h) e passa pelo filtro de Allen.

### F7 — Episódio regional simultâneo *(janela)*

> Caso, na mesma hora, **pelo menos 3 estações** estejam em Moderada ou pior **e** isso
> seja **pelo menos metade das estações operando**, o sistema deve emitir um alerta
> regional com o clima da hora.

**Ação:** alerta em `ar.alertas`; ALTA com 5 ou mais estações ou alguma em "Ruim",
MÉDIA nos outros casos.

Quando uma estação piora, a causa costuma ser local; quando várias pioram na mesma
hora, o problema é da região (calmaria, inversão térmica). Janela **tumbling** de 1 h
com grace de 1 h e `suppress`, para sair um resultado por hora, já fechado. O
`aggregate` guarda o conjunto de estações operando na hora (e não um `count`, para
leitura repetida não contar duas vezes). A regra proporcional impede que estações
caídas escondam o episódio. Uma segunda saída, KTable com adder e subtractor (padrão
do `UserLocations` do Lab2), mantém em `ar.regiao-agora` quem está ruim agora.

---

Os limiares estão em `src/main/resources/config.properties` e podem ser sobrescritos
na linha de comando com `-Dchave=valor`, sem recompilar. Os da Parte 1 foram calibrados
sobre 48 horas reais da rede (ver [A janela móvel da API](#a-janela-móvel-da-api)).

## Kafka Streams

### Configuração comum

Todas as topologias usam `Streams.configuracao` (`streams/Streams.java`):

| | |
|---|---|
| Garantia | `exactly_once_v2` (precisa de 3 brokers), replicação 3 |
| Tempo | `ExtratorTempoEvento`: o tempo de cada registro é a hora da medição, não a de chegada. Sem isso, um replay de 48 h enviado em segundos cairia numa janela só |
| Grace das janelas | 1 h |
| Cache das KTables | 0, com commit a cada 100 ms: cada atualização segue na hora pela topologia |
| Erros | evento corrompido é registrado e pulado (`LogAndContinueExceptionHandler`); erro inesperado troca só a thread afetada (`REPLACE_THREAD`) |
| Estado | RocksDB local, com changelog no cluster |

### Operadores da DSL

| Operador | Tipo | Onde |
|---|---|---|
| `filter` · `peek` | stateless | todas as topologias: leituras válidas, regras e logs |
| `map` · `mapValues` · `selectKey` | stateless | trocar a chave (hora, par de vizinhas, região) e montar os alertas |
| `flatMap` | stateless | F5, F6: um registro por par de vizinhas / por vizinha |
| `split` · `merge` | stateless | F6: ramos OFFLINE e EPISÓDIO e os dois gatilhos; Intervalos: episódios e offline |
| `repartition` · `toTable` | — | co-particionar pares e sessões · F7: leitura atual por estação |
| join KStream-KTable | stateful | F4: medição × clima da hora (`leftJoin`, Lab2) · F6: episódio × última leitura |
| join KStream-GlobalKTable | stateful | F5, F6: vizinhança · F5, F7: clima da hora |
| join KStream-KStream | stateful | F5: self-join dos episódios · F6: offline × episódio (24 h) |
| `groupBy` · `aggregate` · `reduce` | stateful | F4: sequência · Intervalos: episódio e buraco · F6: última leitura · F7: panorama da hora |
| `aggregate` em KTable | stateful | F7: adder + subtractor, quem está ruim agora (Lab2) |
| `TimeWindows` + grace | stateful | F7: tumbling de 1 h, grace de 1 h |
| `SessionWindows` + `suppress` | stateful | episódios: leituras viram intervalos |

### Janelas temporais

| Janela | Onde | Por quê |
|---|---|---|
| Tumbling (`TimeWindows`) | F7, 1 h | as leituras são de hora cheia: cada janela tem uma leitura por estação |
| Session (`SessionWindows`) | episódios, gap 90 min | duração variável; uma hora faltando abre buraco de 2 h e fecha a sessão |
| Join (`JoinWindows`) | F5 e F6, 24 h | junta intervalos de estações vizinhas no mesmo dia |
| Hopping, sliding | não usamos | hopping repetiria alertas (foi a alternativa da F4); sliding serviria à F1, que continuou consumer |

Toda janela fecha quando o stream-time passa do fim mais o grace; com
`suppress(untilWindowCloses)`, só o resultado final sai.

### As topologias

| Aplicação (`application.id`) | Lê | Publica | Sub-topologias | Repartitions |
|---|---|---|---|---|
| `EstagnacaoStreams` (`f4-estagnacao`) | `ar.medicoes`, `clima.condicoes` | `ar.eventos-derivados`, `clima.por-hora` | 4 | 2 |
| `IntervalosStreams` (`intervalos`) | `ar.medicoes` | `ar.intervalos` | 1 | 1 |
| `PlumaStreams` (`f5-pluma`) | `ar.intervalos`, `ar.vizinhanca`, `clima.por-hora` | `ar.alertas`, `ar.vizinhanca` | 2 + 2 globais | 1 |
| `LacunaStreams` (`f6-lacuna`) | `ar.intervalos`, `ar.medicoes`, `ar.vizinhanca` | `ar.alertas`, `ar.vizinhanca` | 2 + 1 global | 3 |
| `RegionalStreams` (`f7-regional`) | `ar.medicoes`, `clima.por-hora` | `ar.alertas`, `ar.regiao-agora` | 3 + 1 global | 2 |

Números tirados do `topology.describe()` de cada aplicação. O desenho de cada
topologia está no javadoc da classe correspondente.

## Diagramas de sequência

### Evento primitivo até o alerta

Percurso de uma leitura comum, de F1 a F3. O tempo todo o Kafka é o único meio de
comunicação entre os componentes — nenhum deles chama o outro diretamente.

```mermaid
sequenceDiagram
    autonumber
    participant API as API IEMA
    participant P as ProdutorIema
    participant TM as ar.medicoes
    participant D as DetectorSubida F1
    participant TA as ar.alertas
    participant N as Notificador
    participant W as Painel

    loop a cada 5 min
        P->>API: GET /api/mapa
        API-->>P: 14 estações (JSON)
        P->>P: filtra as 8 da Grande Vitória
        P->>P: descarta (idEstacao, dataHora) já visto
        alt leitura inédita
            P->>TM: publish key=idEstacao
        else já publicada
            P--)P: ignora
        end
    end

    D->>TM: poll (1 s)
    TM-->>D: Medicao
    D->>D: histórico guarda e compara com 3h atrás
    alt subiu mais de 3 pontos
        D->>TA: publish Alerta F1
    else variação normal
        D--)D: nada a fazer
    end

    N->>TA: poll (1 s)
    TA-->>N: Alerta
    N->>N: grava linha em saida/alertas.csv
    N->>N: atualiza estado em memória

    loop a cada 5 s
        W->>N: GET /api/estado
        N-->>W: estações + alertas + contadores
    end
```

### Evento derivado (F4)

Aqui entram as duas fontes e a sequência de seis horas. No Trabalho 2 a inferência
passou para uma topologia Kafka Streams (`EstagnacaoStreams`), no lugar do
correlacionador com consumer, duas threads e mapas em memória da etapa 1:

```
clima.condicoes ─filter─► selectKey(hora) ─► to(clima.por-hora)
                                                    │
                                   table(clima.por-hora)          KTable, store f4-clima-por-hora
                                                    │
ar.medicoes ─filter(operacional)─► map(chave = hora) ─► leftJoin ─► selectKey(idEstacao)
      ─► groupByKey ─► aggregate(SequenciaEstagnacao)              store f4-sequencia
      ─► toStream ─► filter(confirmou) ─► mapValues(evento) ─► peek ─► to(ar.eventos-derivados)
```

- **Join no padrão do Lab2 (`UserLocationTemp`).** O clima é uma KTable com chave =
  hora cheia. A medição troca de chave para a sua hora com `map`, e o Streams cria o
  tópico de repartition que deixa medição e clima da mesma hora co-particionados.
  É `leftJoin`: uma hora sem clima não some do stream (o que quebraria a sequência).
  Se a hora não tem clima, vale o último clima conhecido com até 2 h.
- **`aggregate` por estação.** `SequenciaEstagnacao` é uma pequena máquina de estados
  guardada no state store: horas consecutivas acima de 40, um evento por episódio,
  descarte de leituras repetidas e reinício quando o replay volta no tempo.
- **Store sem cache.** O evento só existe na atualização que confirma o episódio; com
  cache, ela poderia ser coalescida com a seguinte e o evento se perderia.
- **Sincronização pelo tempo do evento.** O Streams processa medição e clima na ordem
  do tempo do evento. O correlacionador antigo precisava esperar 20 s pelo clima no
  início do replay; a topologia não precisa.
- O evento derivado e o `AlertaEstagnacao` não mudaram: o contrato é o tópico.

```mermaid
sequenceDiagram
    autonumber
    participant TM as ar.medicoes
    participant TC as clima.condicoes
    participant S as EstagnacaoStreams
    participant TD as ar.eventos-derivados
    participant A as AlertaEstagnacao
    participant TA as ar.alertas

    TC->>S: CondicaoClima
    S->>S: selectKey(hora) → clima.por-hora → KTable
    TM->>S: Medicao
    S->>S: map(chave = hora) + leftJoin com o clima da hora
    S->>S: aggregate: sequência da estação (state store)

    alt IQAr no limite ou abaixo
        S->>S: encerra o episódio da estação
    else 6 horas consecutivas acima, ainda não anunciado
        S->>S: vento médio < 8 km/h? chuva acumulada = 0?
        alt todas as condições satisfeitas
            Note over S: conhecimento inferido — nenhuma<br/>leitura isolada revela isto
            S->>TD: publish EPISODIO_ESTAGNACAO
        else alguma condição falha
            S--)S: não é estagnação
        end
    end

    A->>TD: poll
    TD-->>A: EventoEstagnacao
    A->>TA: publish Alerta F4 (severidade ALTA)
```

### Propagação de pluma (F5)

Das leituras ao alerta, passando pelos intervalos e pela álgebra de Allen:

```mermaid
sequenceDiagram
    autonumber
    participant TM as ar.medicoes
    participant I as IntervalosStreams
    participant TI as ar.intervalos
    participant P as PlumaStreams
    participant TA as ar.alertas

    TM->>I: leituras de A e B, hora a hora
    I->>I: session window (gap 90 min, grace 1 h) por estação
    Note over I: suppress: só sai a sessão fechada
    I->>TI: EPISODIO de A [início, fim)
    I->>TI: EPISODIO de B [início, fim)
    TI->>P: episódios
    P->>P: join com a GlobalKTable de vizinhança + flatMap (chave = par A-B)
    P->>P: self-join stream-stream (24 h): o par sai nas duas ordens
    P->>P: Allen.relacao(A, B): BEFORE ≤ 3 h, MEETS ou OVERLAPS?
    alt A precede B
        P->>P: clima da hora em que chega a B (GlobalKTable clima.por-hora)
        alt vento sopra de A para B (±45°)
            P->>TA: publish Alerta F5 (origem, destino, relação, defasagem)
        else vento em outra direção
            P--)P: coincidência no tempo, não é pluma
        end
    else simultâneos ou B antes de A
        P--)P: descarta (a ordem inversa ou a F7 cuidam disso)
    end
```

> Os diagramas usam Mermaid, que o GitHub renderiza direto no README. Para visualizar
> localmente, o VS Code tem a extensão *Markdown Preview Mermaid Support*, ou cole o
> bloco em <https://mermaid.live>.

## Tópicos

| Tópico | Chave | Partições | Replicação | Conteúdo |
|---|---|---|---|---|
| `ar.medicoes` | `idEstacao` | 3 | 3 | evento primitivo |
| `clima.condicoes` | fixa | 1 | 3 | vento e chuva |
| `ar.eventos-derivados` | `idEstacao` | 3 | 3 | evento derivado (F4) |
| `ar.alertas` | tipo do alerta | 3 | 3 | saída unificada de F1 a F7 |
| `clima.por-hora` | hora cheia | 1 (compactado) | 3 | clima por hora (KTable na F4, GlobalKTable em F5 e F7) |
| `ar.intervalos` | `idEstacao` | 3 | 3 | episódios e períodos offline (Allen) |
| `ar.vizinhanca` | `idEstacao` | 1 (compactado) | 3 | pares de vizinhas (GlobalKTable de F5 e F6) |
| `ar.regiao-agora` | fixa | 1 (compactado) | 3 | estações em Moderada ou pior agora (F7) |

Os tópicos internos das topologias (repartition e changelog dos state stores) são
criados pelo próprio Kafka Streams, com o `application.id` como prefixo. Na F4:
`f4-estagnacao-f4-medicao-por-hora-repartition`,
`f4-estagnacao-f4-medicao-por-estacao-repartition` e os changelogs de
`f4-clima-por-hora` e `f4-sequencia`.

Chavear por `idEstacao` aplica a partição semântica da Aula 4: toda leitura de uma
estação cai na mesma partição e, portanto, chega em ordem — do que dependem as regras
temporais de F1, F4 e dos intervalos.

## Estrutura

```
src/main/java/br/ufes/soe/ar/
├── allen/         álgebra de intervalos de Allen: Intervalo, RelacaoAllen (13), Allen
├── modelo/        Medicao, CondicaoClima, Alerta, EventoEstagnacao, Faixa,
│                  IntervaloEstacao, EstacaoVizinhanca
├── serde/         JsonSerializer / JsonDeserializer / JsonSerde (padrão do Lab2, genérico)
├── infra/         clientes HTTP das APIs, config, tópicos, estações, vizinhança, tempo do evento
├── produtor/      ProdutorIema, ProdutorClima, ProdutorReplay
├── consumidor/    os detectores F1 a F3, AlertaEstagnacao, Notificador e o painel
└── streams/       Kafka Streams: configuração comum e extrator do tempo do evento
    ├── estagnacao/    F4: topologia, sequência por estação e regra
    ├── intervalos/    episódios (session window) e períodos offline -> ar.intervalos
    ├── vizinhanca/    pareamento de intervalos de estações vizinhas (GlobalKTable)
    ├── pluma/         F5
    ├── lacuna/        F6
    └── regional/      F7

src/main/resources/
├── config.properties   limiares, intervalos e configuração do Streams
└── painel.html         painel web com o mapa

src/test/java/br/ufes/soe/ar/   testes JUnit (TopologyTestDriver para cada topologia, Allen, serde, dedup)

simulador-iema/    simulador da API do IEMA e da Open-Meteo (Python, FastAPI), com testes
```

## Validação

| Componente | Situação |
|---|---|
| Cluster, tópicos e Kafka UI | pronto |
| `ProdutorIema` (com deduplicação persistente) | pronto |
| `ProdutorClima` | pronto |
| `ProdutorReplay` | pronto |
| F1 `DetectorSubida` | pronto e verificado |
| F2 `DetectorFaixa` | pronto — ver ressalva abaixo |
| F3 `DetectorSensor` | pronto e verificado |
| F4 `EstagnacaoStreams` + `AlertaEstagnacao` | pronto, testado e verificado no cluster |
| `IntervalosStreams`, F5 `PlumaStreams`, F6 `LacunaStreams`, F7 `RegionalStreams` | prontos, testados e verificados no cluster |
| `simulador-iema/` | pronto e testado |
| `Notificador` (CSV + painel HTTP com mapa) | pronto e verificado |

Três níveis de validação:
1. **Testes de unidade:** 88 testes Java (`mvn test`), com as topologias no
   `TopologyTestDriver`, e 32 testes do simulador (pytest), inclusive o contrato JSON
   que o Java lê.
2. **Ponta a ponta sem Kafka:** o histórico do simulador, lido pelos clientes Java e
   passado pelas cinco topologias encadeadas, gerou exatamente os alertas esperados
   (2 de F5, 2 de F6 e 3 de F7), sem alerta espúrio da linha de base.
3. **Cluster real:** 3 brokers, simulador e todos os processos rodando. Saíram F1 a F7:
   o evento derivado da F4, duas plumas (OVERLAPS), a lacuna ao vivo e a confirmação
   (CONTAINS, ALTA) e os episódios regionais.

Todas as funcionalidades dos dois enunciados estão implementadas.

### A janela móvel da API

O endpoint por estação devolve sempre as **últimas ~48 horas**, então o que o sistema
consegue detectar muda de um dia para o outro. Medido na prática:

| Dia | Maior subida em 3h | F1 dispara? |
|---|---|---|
| 20/09 | 16,7 pontos (Jardim Camburi) | sim, 7 alertas |
| 21/09 | 3,6 pontos (Vila Capixaba) | só com limiar 3,0 |

Foi por isso que `f1.delta.minimo` ficou em **3,0** e não em 5,0: com 5,0 o sistema
passaria dias inteiros sem gerar um único evento de F1, e a apresentação poderia cair
justamente num desses dias. É também o motivo do simulador: com dados reais, as
situações novas são raras e não têm hora marcada.

**Ressalva sobre F2.** O detector funciona, mas depende de existir uma transição de
piora na janela. Nas janelas observadas na Parte 1 a Enseada do Suá já entrava em
"Moderada" e só melhorava — o episódio começou antes do alcance da API. F2 foi
verificado pelo caminho inverso (detecta e registra a melhora de Moderada para Boa)
e, na Parte 2, com o cenário `mudanca-faixa` do simulador.

### Cadeia do evento derivado

```
ar.medicoes ──┐
              ├─> EstagnacaoStreams ─> ar.eventos-derivados ─> AlertaEstagnacao ─> ar.alertas
clima.condicoes ┘   (Kafka Streams)
```

Na etapa 1, com o correlacionador, a cadeia foi verificada de ponta a ponta em
21/09/2026 com dados reais: o episódio da Enseada do Suá gerou o evento
`EPISODIO_ESTAGNACAO` (6h acima do limite, IQAr de 49,9 a 53,6, vento médio 6,4 km/h,
chuva zero), que virou alerta de severidade ALTA. Na etapa 2, a topologia gerou o
mesmo tipo de evento no cluster com o cenário `estagnacao` do simulador.
