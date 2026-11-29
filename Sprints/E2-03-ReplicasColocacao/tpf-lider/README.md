# tpf-lider

Líder do arquivo: um `LeaderBot` em Java (JDA). Requer Java 17+ e Maven.

- **E2-01** — bot Discord com os 7 comandos e a validação dos argumentos e do papel `admin-arquivo`.
- **E2-02** — caminho de escrita local: cada `/registar`, cada mensagem em `#arquivo` e cada registo de
  `/rajada` recebe um LSN, é gravado em `registos.log` com fsync antes da resposta e entra no chunk
  aberto, que é selado por tamanho ou por tempo, cifrado (HKDF + AES-256-GCM) e gravado em `selados/`.
- **E2-03 (este sprint)** — o líder passa a falar com réplicas voluntárias através de um hub pub/sub
  sobre WebSocket (`PubSubHub`, no mesmo processo). As réplicas registam-se com um token de uso único e
  autenticam-se por desafio-resposta Ed25519; o líder acompanha o seu estado por heartbeats; cada chunk
  selado é colocado em R = 3 réplicas por rendezvous hashing ponderado pelo espaço livre e enviado com
  `STORE`; fica `DURAVEL` quando os ACK válidos chegam a max(W_MIN, ⌊R/2⌋+1); o catálogo regista onde
  estão as cópias. As réplicas só guardam texto cifrado.

`/config` e `/recuperar` mantêm a resposta provisória. Ficam para os sprints seguintes o manifesto
cifrado, a reconciliação (reparar cópias quando réplicas falham, entram ou saem, e convergir depois de
`/config r`), `DELETE`, os desafios de posse, `FETCH`, a recuperação a partir das réplicas e o
`ArquivoCheck`.

O projeto da réplica está em [`../tpf-replica`](../tpf-replica/README.md).

## No Discord

- Na aplicação do bot, em **Bot**, ativar o intent **Message Content**.
- Convidar o bot com os scopes `bot` e `applications.commands` e as permissões de ver canais,
  ler e enviar mensagens.
- O servidor tem de ter o canal `#arquivo` e o papel `admin-arquivo`.

## Configurar o token

Copiar `bot.properties.example` para `bot.properties` e preencher os dois valores:

| Chave | Valor |
| --- | --- |
| `DISCORD_TOKEN` | Token do bot, gerado no Developer Portal |
| `DISCORD_GUILD_ID` | ID do servidor (botão direito no servidor, *Copiar ID*, com o modo de programador ativo) |

Em alternativa, definir variáveis de ambiente com os mesmos nomes, que têm prioridade sobre o
ficheiro. O `bot.properties` está no `.gitignore` e nunca deve ser adicionado ao repositório.

## Arrancar

Na pasta `tpf-lider`:

```bash
mvn compile exec:java                              # com Discord
mvn compile exec:java "-Dexec.args=consola"        # sem Discord, comandos pela consola
```

O líder abre o `PubSubHub` em `ws://0.0.0.0:8765` (no Windows, a primeira vez, a firewall pode pedir
autorização para o Java aceitar ligações). Quando tudo corre bem, a consola mostra os parâmetros,
`HUB a escuta em ws://0.0.0.0:8765`, o número de chunks do catálogo e de réplicas registadas e
`registos.log: o próximo LSN é <n>`.

O **modo consola** usa exatamente os mesmos métodos do bot e serve para ensaiar as réplicas sem Discord:

```text
registar <texto> | rajada <n> <intervalo-ms> | estado | replica-token | replica-remover <id> | sair
```

Os comandos continuam registados no servidor desde um arranque anterior (`REGISTAR_COMANDOS = false`
no início do `LeaderBot`; os 7 comandos são os mesmos do E2-01).

### Parâmetros

Todos podem ser alterados com propriedades de sistema (no PowerShell, com aspas à volta de cada `-D`),
por exemplo `mvn compile exec:java "-Dtpf.r=5" "-Dtpf.ackTimeout=2000"`:

| Propriedade | Constante em `Wire` | Por omissão | |
| --- | --- | --- | --- |
| `tpf.chunkMax` | `CHUNK_MAX_BYTES` | 65536 | E2-02 |
| `tpf.pad` | `PAD_BYTES` | 4096 | E2-02 |
| `tpf.selagem` | `SELAGEM_MS` | 5000 | E2-02 |
| `tpf.porto` | `PORTO` | 8765 | porto do `PubSubHub` |
| `tpf.hb` | `PERIODO_HB_MS` | 2000 | período dos heartbeats |
| `tpf.suspeita` | `SUSPEITA_MS` | 6000 | 3 heartbeats falhados → `SUSPEITA` |
| `tpf.morta` | `MORTA_MS` | 10000 | 5 heartbeats falhados → `MORTA` |
| `tpf.tokenValidade` | `TOKEN_VALIDADE_MS` | 600000 | 10 min |
| `tpf.r` | `R` | 3 | cópias por chunk |
| `tpf.wmin` | `W_MIN` | 2 | mínimo absoluto de ACK |
| `tpf.ackTimeout` | `ACK_TIMEOUT_MS` | 4000 | espera por ACK em cada ronda |
| `tpf.maxRondas` | `MAX_RONDAS` | 3 | rondas de `STORE` por chunk, contando com a primeira |
| `tpf.margem` | `MARGEM_BYTES` | 65536 | folga exigida além do tamanho do chunk |
| `tpf.alfa` | `ALFA` | 1.0 | expoente do espaço livre na colocação |
| `tpf.backoffMin` / `tpf.backoffMax` | `BACKOFF_MIN_MS` / `BACKOFF_MAX_MS` | 1000 / 30000 | usados pela réplica |

A maioria não é uma constante: `Wire.maioria(r)` = ⌊r/2⌋+1, e `Wire.acksDuravel(r)` =
max(W_MIN, ⌊r/2⌋+1), ou seja 2 com R = 3 e 3 com R = 5. Um valor inválido recusa o arranque, tal como
`SUSPEITA_MS ≥ MORTA_MS` ou um W_MIN maior do que R (nenhum chunk ficaria `DURAVEL`).

## Comandos

| Comando | Argumentos | Só `admin-arquivo` | Neste sprint |
| --- | --- | --- | --- |
| `/registar` | `texto` | | regista e responde com o LSN |
| `/estado` | | | estado, ocupação e chunks de cada réplica; totais `SELADO`, `DURAVEL` e subreplicados |
| `/config r` | `n` (≥ 1) | sim | provisório |
| `/recuperar` | `de` (≥ 0), `ate` (≥ `de`) | | provisório |
| `/replica-token` | | sim | token de uso único, válido 10 min, numa resposta **efémera** |
| `/replica-remover` | `id` | sim | revoga a chave, fecha a ligação e exclui a réplica da colocação |
| `/rajada` | `n` (≥ 1), `intervalo-ms` (≥ 0) | sim | injeta `n` registos sintéticos |

As mensagens enviadas para `#arquivo` são registadas pelo mesmo método de `/registar`. O token de
`/replica-token` só aparece a quem o pediu e nunca é escrito nos eventos (só `TOKEN gerado;valido-ate=…`).
`/replica-remover` não mexe nas cópias que a réplica já tem: continuam no catálogo e são tratadas no
próximo sprint.

## Ficheiros do líder

| Ficheiro | Conteúdo |
| --- | --- |
| `master.key` | 32 bytes aleatórios, gerados no primeiro arranque, só com leitura para o dono. **Nunca sai do líder.** |
| `registos.log` | Uma linha por registo: `lsn;instante;autor;canal;texto`, com o texto em Base64 (UTF-8) |
| `eventos-lider.txt` | Uma linha por evento: `instante;EVENTO;detalhe` |
| `selados/<chunkId>.bin` / `.hdr` | O chunk cifrado e o seu cabeçalho `keyVersion;salt;nonce` |
| `catalogo.txt` | **E2-03.** Uma linha por chunk: `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` |
| `replicas.txt` | **E2-03.** Uma linha por réplica registada: `id;chavePublicaB64` (Ed25519, X.509) |

Todos estão no `.gitignore`. `catalogo.txt` e `replicas.txt` são reescritos de forma atómica
(temporário com `force` + `ATOMIC_MOVE`) a cada alteração e lidos no arranque; uma linha mal formada
recusa o arranque, como em `registos.log`.

### catalogo.txt

```text
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
3f9c…e1;1;118;65552;r1,r3,r2;DURAVEL
```

- `tamanho` é o tamanho do `.bin` (o que cada réplica guarda e o que se reserva).
- `replicas` são as réplicas com cópia confirmada por um ACK válido, separadas por vírgulas.
- `SELADO` ainda não cumpre a durabilidade; `DURAVEL` cumpre (ACK válidos ≥ max(W_MIN, ⌊R/2⌋+1)).
- **Subreplicado** não é um estado: é ter menos de R cópias. Um chunk pode ser `DURAVEL` e
  subreplicado ao mesmo tempo (2 de 3 cópias).

## Protocolo líder–réplicas

Mensagens de texto, campos separados por `;`, valores binários em Base64.

### Tópicos

| Tópico | Publica | Subscreve | Uso |
| --- | --- | --- | --- |
| `tpf-r-<id>` | líder | só a réplica `<id>` | pedidos dirigidos (`STORE`) |
| `tpf-ctl` | líder | todas as réplicas | difusão (usado a partir do próximo sprint) |
| `tpf-lider` | réplicas | líder (no próprio processo, sem rede) | `HB`, `INVENTARIO`, `ACK` |

### Mensagens

| Sentido | Mensagem | Notas |
| --- | --- | --- |
| réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` | primeiro registo |
| réplica → hub | `OLA;<id>` | ligações seguintes |
| hub → réplica | `DESAFIO;<nonceB64>` | 32 bytes de `SecureRandom`, novos em cada ligação, descartados depois de uma tentativa |
| réplica → hub | `PROVA;<id>;<assinaturaB64>` | Ed25519 da string UTF-8 `"tpf-registo\|" + id + "\|" + nonceB64` |
| hub → réplica | `OK;<id>` | autenticada (**acrescento** a este protocolo, para a réplica saber quando subscrever e repor o backoff) |
| réplica → hub | `SUB;<topico>` | só `tpf-r-<o seu id>` e `tpf-ctl` |
| réplica → hub | `PUB;tpf-lider;<mensagem>` | entregue ao líder com o id autenticado da ligação |
| hub → réplica | `PUB;<topico>;<mensagem>` | o que o líder publicou num tópico que a réplica subscreveu |
| réplica → líder | `HB;<id>;<usados>;<quota>` | a cada `PERIODO_HB_MS`; é assim que o líder conhece a quota |
| réplica → líder | `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | depois de cada ligação |
| líder → réplica | `STORE;<chunkId>;<hdrB64>;<binB64>` | em `tpf-r-<id>` |
| réplica → líder | `ACK;<id>;<chunkId>;<sha256>` | só depois de gravar o `.hdr` e o `.bin` |

Códigos de fecho da ligação, com o motivo em texto (e um evento `ERRO` no líder):

| Código | Motivo |
| --- | --- |
| 4000 | protocolo: mensagem fora de ordem (`SUB`/`PUB` antes da `PROVA`, segundo `OLA`, `PROVA` sem desafio) ou mal formada |
| 4001 | autenticação: token inválido/expirado/usado, assinatura inválida, id registado com outra chave, réplica desconhecida |
| 4002 | réplica removida por `/replica-remover` |
| 4003 | tópico proibido (`SUB`/`PUB` no tópico de outra réplica, `PUB` fora de `tpf-lider`) |
| 4004 | ligação substituída por uma ligação nova da mesma réplica |

### Registo e autenticação

```text
            OLA válido                 PROVA válida
   NOVA ───────────────► DESAFIADA ──────────────────► AUTENTICADA ──► SUB / PUB
     │                       │                              │
     └─ outra coisa ─► 4000  └─ outra coisa / inválida ─►   └─ OLA, PROVA ─► 4000
                                4000 / 4001                    tópico alheio ─► 4003
```

- Primeiro registo: o token tem de ter sido gerado por `/replica-token`, não ter sido usado e ter
  menos de 10 min. Só depois de uma `PROVA` válida (assinada com a chave enviada no `OLA`) é que o
  token é consumido (de forma atómica, `ConcurrentHashMap.remove`) e a réplica é gravada em
  `replicas.txt`. Uma `PROVA` inválida não consome o token.
- Ligações seguintes: `OLA;<id>` e a `PROVA` verificada com a chave de `replicas.txt`. Um `OLA` com um
  id já registado e outra chave é recusado; com a mesma chave é tratado como uma religação.
- Só classes do JDK: `KeyPairGenerator`, `Signature` e `KeyFactory` com `"Ed25519"`,
  `X509EncodedKeySpec` (hub) e `PKCS8EncodedKeySpec` (réplica).

### Estado das réplicas (`ReplicaRegistry` e `HeartbeatMonitor`)

Por réplica: estado (`VIVA`, `SUSPEITA`, `MORTA`), quota e usados do último `HB`, reservados e o
instante do último heartbeat. Livre efetivo = `quota − usados − reservados`.

```text
          HB                sem HB há SUSPEITA_MS        sem HB há MORTA_MS
 (todos) ───► VIVA ───────────────────────► SUSPEITA ───────────────────► MORTA
                ▲                               │                           │
                └─────────── HB ────────────────┴────────── HB ─────────────┘
```

Um temporizador (`estado-replicas`) aplica os limites a cada 500 ms e cada transição dá
`ESTADO <id> <antigo> -> <novo>`. As réplicas de `replicas.txt` começam `MORTA` até ao primeiro `HB`.
`SUSPEITA` continua candidata à colocação; só `MORTA` a exclui.

### Colocação (`Placement`)

```text
u     = (v + 0.5) / 2^53,  v = primeiros 53 bits de SHA-256(chunkId + "|" + replicaId)    u ∈ ]0,1[
score = livre^ALFA / −ln(u)
choose(chunkId, tamanho, count, vivas, exclude):
    candidatas = vivas − exclude, com livre ≥ tamanho + MARGEM_BYTES
    ordena por score decrescente e devolve até count
```

É determinística: o mesmo chunk com o mesmo estado dá sempre a mesma escolha. `reserveAndChoose` do
`ReplicaRegistry` constrói as candidatas (réplicas não `MORTA`), chama `Placement.choose` e soma
`tamanho` aos reservados das escolhidas, tudo na mesma secção sincronizada. Um ACK válido passa o
tamanho de reservados para usados (`confirmarReserva`); o fim de `ACK_TIMEOUT_MS` liberta-o (`libertar`).

### Escrita replicada (`Replicador`) e catálogo (`Catalog`)

Continua o caminho do E2-02 depois de o chunk ser selado e gravado em `selados/`:

1. O chunk entra no catálogo `SELADO`.
2. `reserveAndChoose(chunkId, tamanho, R, {})`. Com menos de R réplicas, `SUBREPLICADO` e envia às que há.
3. `STORE` publicado em `tpf-r-<id>` de cada escolhida.
4. Um `ACK` só é aceite se o hash for igual ao `chunkId`, se o `<id>` da mensagem for o id autenticado
   da ligação e se essa réplica recebeu o `STORE` deste chunk. A réplica passa a ser uma cópia.
5. `DURAVEL` quando os ACK válidos chegam a W_MIN **e** a ⌊R/2⌋+1.
6. Passado `ACK_TIMEOUT_MS` com menos de R cópias, liberta as reservas pendentes e repete
   `reserveAndChoose(chunkId, tamanho, R − confirmadas, tentadas)`, excluindo todas as réplicas já
   tentadas, até R cópias ou `MAX_RONDAS` rondas (mesmo depois de `DURAVEL`).
7. O catálogo é reescrito de forma atómica a cada alteração.

Um ACK atrasado de uma réplica que recebeu o `STORE` numa ronda anterior continua a contar como cópia;
um ACK repetido não conta duas vezes. Quando chega um `INVENTARIO`, o líder compara-o com o catálogo e
regista `INVENTARIO <id> <n> chunks;catalogo=…;em-falta=…;fora-do-catalogo=…` (a reparação é do próximo
sprint).

### Eventos do líder

```text
<instante>;REGISTO;lsn=<lsn>;autor=<autor>;canal=<canal>                         E2-02
<instante>;SELADO;chunkId=<id>;lsnDe=…;lsnAte=…;registos=…;tamanho=…;bin=…;motivo=… E2-02
<instante>;HUB;a escuta em ws://0.0.0.0:<porto> (<n> replicas registadas)
<instante>;TOKEN;gerado;valido-ate=<hh:mm:ss>
<instante>;REPLICA-REGISTADA;<id>          <instante>;REPLICA-REMOVIDA;<id>
<instante>;LIGADA;<id>;<ip:porto>          <instante>;DESLIGADA;<id>;codigo=<c>
<instante>;ESTADO;<id> <antigo> -> <novo>
<instante>;STORE;<chunkId> -> <id>
<instante>;ACK;<chunkId> <id>
<instante>;ACK-REJEITADO;<chunkId> <id> <motivo>     motivo: hash-difere | id-difere(<id>) | sem-store
<instante>;DURAVEL;<chunkId>
<instante>;SUBREPLICADO;<chunkId> <n>/<R>
<instante>;RONDA;<chunkId> <k>
<instante>;SEM-ACK;<chunkId> <id>                    fim da ronda sem ACK dessa réplica
<instante>;REPLICADO;<chunkId> <R>/<R>
<instante>;INVENTARIO;<id> <n> chunks;catalogo=<m>;em-falta=<k>;fora-do-catalogo=<j>
<instante>;ERRO;<origem>;…
```

Na consola aparecem sem o instante, por exemplo `STORE 3f9c…e1 -> r2`.

## Concorrência

Threads do líder:

| Thread | O que faz |
| --- | --- |
| JDA (eventos do gateway) | `/registar`, mensagens de `#arquivo`, `/estado`, `/replica-token`, `/replica-remover`, `/rajada` (só arranca) |
| WebSocket (`WebSocketSelector` e `WebSocketWorker-N` do Java-WebSocket) | `onOpen`, `onMessage`, `onClose`; entrega `HB`, `INVENTARIO` e `ACK` ao líder |
| `selagem` | selagem por tempo (`SELAGEM_MS`), que chama o `Replicador` |
| `rajada` | registos sintéticos de `/rajada` (podem selar por tamanho) |
| `estado-replicas` | `atualizarEstados` a cada 500 ms (`SUSPEITA_MS`, `MORTA_MS`) |
| `ack-timeout` | fim das rondas de `STORE` (`ACK_TIMEOUT_MS`) |

Estruturas partilhadas:

| Estrutura | Threads | Sincronização |
| --- | --- | --- |
| caminho de escrita (`proximoLsn`, chunk aberto, `registos.log`, `selados/`, `.selagem.tmp`) | JDA, rajada, selagem | métodos `synchronized` do `LeaderBot` |
| `ReplicaRegistry` (estado, quota, usados, reservados) e os seus `HeartbeatMonitor` | WebSocket (`HB`, `ACK`), selagem/rajada (`reserveAndChoose`), ack-timeout (`libertar`), estado-replicas, JDA | métodos `synchronized` do registo; escolha e reserva na mesma secção |
| `Catalog` (entradas, `catalogo.txt`, `.catalogo.tmp`) | selagem/rajada, WebSocket, ack-timeout, JDA | métodos `synchronized` do catálogo |
| rondas de cada chunk (`Replicador`) | selagem/rajada (`replicar`), WebSocket (`onAck`), ack-timeout (`fimDeRonda`), JDA | métodos `synchronized` do `Replicador` |
| `PubSubHub`: `subscricoes`, `tokens`, réplicas registadas, ligações autenticadas | WebSocket, `Replicador` (`publish`), JDA | `ConcurrentHashMap` e conjuntos concorrentes |
| `replicas.txt` e `.replicas.tmp` | WebSocket (registo), JDA (remover) | monitor `registo` do hub |
| estado de cada ligação (`Sessao`) | o worker dessa ligação e `onClose` | `synchronized (sessao)` |
| `eventos-lider.txt` | todas | monitor próprio da classe `Eventos` |

**Ordem dos monitores** (sempre a mesma, por isso não há deadlock): `LeaderBot` → `Replicador` →
`ReplicaRegistry` → `HeartbeatMonitor` → `Eventos`, e `Replicador` → `Catalog` → `Eventos`. O hub
adquire `Sessao` → (`registo` | `ReplicaRegistry`) → `Eventos` e entrega as mensagens ao líder **fora**
do monitor da sessão. Nenhuma classe chama uma que esteja antes dela na ordem. No E2-02 o método
`evento` era `synchronized` no `LeaderBot`; agora é a classe `Eventos`, para o `Replicador` (com o seu
monitor) poder registar eventos sem precisar do monitor do `LeaderBot`, que a selagem já segura.

Cada gravação atómica tem o seu temporário (`.selagem.tmp`, `.catalogo.tmp`, `.replicas.tmp`), porque
são protegidas por monitores diferentes: com um só temporário, duas threads podiam escrever nele ao
mesmo tempo e mover o ficheiro errado.

## Lançar N réplicas

Ver o [README da réplica](../tpf-replica/README.md). Em resumo, com o líder a correr:

1. `/replica-token` (ou `replica-token` no modo consola), uma vez por réplica nova.
2. Na pasta `tpf-replica`: `mvn -q compile` e depois, por réplica,
   `java -cp target/classes tpf.ReplicaService r1 ws://localhost:8765 8388608 <token>`
   (ou `.\lancar-replicas.ps1 -Tokens <t1>,<t2>,<t3>`).
3. Nas vezes seguintes, sem token: `.\lancar-replicas.ps1 -N 3`.

## Testes

```bash
mvn test
```

| Teste | O que confere |
| --- | --- |
| `ChunkCryptoTest` | E2-02: cifra, alterações detetadas, HKDF (RFC 5869) |
| `PlacementTest` | determinismo, `u` ∈ ]0,1[, exclusão e margem, distribuição com α = 0, 1 e 2 (experiência 5) |
| `ReplicaRegistryTest` | `VIVA → SUSPEITA → MORTA → VIVA`, reservas, `reserveAndChoose` atómico com 32 threads |
| `CatalogTest` | `DURAVEL` ao 2.º ACK com R = 3, formato de `catalogo.txt`, recarga, linhas inválidas |
| `ReplicadorTest` | R cópias distintas, ACK rejeitados (hash, id, sem `STORE`), nova ronda que exclui as tentadas, 2 e 1 réplicas, ACK atrasado |
| `PubSubHubTest` | de ponta a ponta com clientes WebSocket do JDK: registo, token reutilizado/expirado/inventado, `PROVA` com outra chave/outro id/repetida, mensagens fora de ordem, tópicos proibidos, encaminhamento, `/replica-remover` |

## Experiências

Os comandos podem ser dados no Discord ou no modo consola (sem `/`).

1. **Registo.** `/replica-token` três vezes e arrancar `r1`, `r2` e `r3`, cada uma com o seu token:
   aparecem em `replicas.txt` e em `/estado`. Arrancar `r4` com o token de `r1`: a réplica termina com
   `ERRO o hub recusou a replica (token invalido, expirado ou ja usado)`. Token expirado: arrancar o
   líder com `"-Dtpf.tokenValidade=60000"` e esperar 1 min. `PROVA` com outra chave: arrancar com
   `-Dtpf.falha=prova-chave` e um token novo; é recusada (`assinatura invalida`) e o token continua
   válido para a réplica certa.
2. **Estados.** Parar `r1` (Ctrl+C): `ESTADO r1 VIVA -> SUSPEITA` ao fim de ~6 s e `SUSPEITA -> MORTA` ao
   fim de ~10 s, visíveis em `/estado`. Voltar a arrancá-la (sem token): `ESTADO r1 MORTA -> VIVA` e
   `INVENTARIO r1 …`.
3. **Backoff.** Parar o líder: `eventos-r1.txt` mostra `DESLIGADO` e `RELIGAR 1000`, `2000`, `4000`,
   `8000`, `16000`, `30000`, `30000`, … Ao voltar a arrancar o líder, `LIGADO`, e o backoff volta a 1 s.
4. **Escrita replicada.** Com ≥ 3 réplicas vivas, `/rajada 50 0` (para ter vários chunks, arrancar o líder
   com `"-Dtpf.chunkMax=8192"`, ou usar `/rajada 50 200`, que sela por tempo). Cada chunk dá 3 `STORE`,
   3 `ACK`, `DURAVEL` e `REPLICADO … 3/3`; `/estado` mostra todos `DURAVEL` e 0 subreplicados; em cada
   réplica, `java -cp target/classes tpf.ReplicaService verificar r1` dá `OK` em todos os `.bin`.
5. **Distribuição.** `mvn -q compile exec:java "-Dexec.args=distribuicao"`: 10 000 chunkIds, 4 réplicas
   com 8, 2, 4 e 6 MB livres, sem reservas, para α = 0, 1 e 2. Esperado com α = 1: ~40 %, 10 %, 20 % e
   30 %; com α = 0: ~25 % cada; com α = 2: ~53 %, 3 %, 13 % e 30 %.
6. **Subreplicação.** Só com 2 réplicas vivas: `SUBREPLICADO <c> 2/3` e `DURAVEL`. Só com 1: `SELADO` e
   `SUBREPLICADO <c> 1/3`. `/estado` conta-os como subreplicados.
7. **Quota pequena.** Uma réplica com `quotaBytes` 10000 nunca é escolhida (livre < tamanho + 64 KB).
   Para a ver recusar um `STORE`, arrancá-la com `-Dtpf.falha=quota:100000000` (anuncia 100 MB e tem
   10 KB): regista `QUOTA`, o líder regista `SEM-ACK` e a ronda seguinte escolhe outra réplica.
8. **Hash errado.** 4 réplicas, uma delas com `-Dtpf.falha=hash`: `ACK-REJEITADO <c> r4 hash-difere`,
   `DURAVEL` com as outras duas, `SEM-ACK`, `RONDA <c> 2` e `STORE <c> -> <4.ª réplica>`, até
   `REPLICADO <c> 3/3`.
9. **ACK com outro id.** Uma réplica com `-Dtpf.falha=id:r2`: `ACK-REJEITADO <c> r1 id-difere(r2)`.

## Critérios de aceitação

| Critério | Como se verifica |
| --- | --- |
| Token válido regista; reutilizado, expirado ou com `PROVA` inválida não | experiência 1; `PubSubHubTest` |
| Religação só com `OLA;<id>` + desafio; `PROVA` repetida, outra chave ou outro id recusados | `-Dtpf.falha=prova-repetida`, `prova-chave`, `prova-id`; `PubSubHubTest` |
| Mensagens antes da `PROVA` e `SUB`/`PUB` em `tpf-r-<outra>` desligam e registam `ERRO` | `-Dtpf.falha=antes-prova`, `sub-outra`, `pub-outra`; `PubSubHubTest` |
| `/replica-token` efémero e só com `admin-arquivo` | `setEphemeral(true)`; `COMANDOS_ADMIN` |
| Estados por heartbeats em `/estado`; religação com backoff | experiências 2 e 3; `ReplicaRegistryTest` |
| `reserveAndChoose` atómico | `ReplicaRegistryTest.reserveAndChooseEAtomico` |
| Colocação determinística e distribuição próxima do esperado | experiência 5; `PlacementTest` |
| R réplicas distintas, `DURAVEL` com W_MIN e maioria, subreplicados em `/estado` | experiências 4 e 6; `ReplicadorTest` |
| ACK só depois de gravar; hash errado ou id diferente rejeitado | `ArmazemChunks.guardar`; experiências 8 e 9 |
| `catalogo.txt` atómico, sobrevive ao reinício e coerente com as réplicas | `CatalogTest`; `INVENTARIO` sem `em-falta` depois de reiniciar |
| Nenhuma réplica tem texto em claro, a master key ou o catálogo | `Select-String -Path ..\tpf-replica\dados-*\* -SimpleMatch "Lorem"` vazio; a réplica só recebe `STORE` |

## Perguntas de reflexão

**1. Porque é preciso um token se a réplica já se autentica com Ed25519? O que acontece se um token
for intercetado durante os 10 minutos?**
A assinatura Ed25519 só prova que quem está do outro lado tem a chave privada de uma chave pública;
no primeiro contacto o hub ainda não conhece nenhuma chave, e qualquer máquina pode gerar um par. O
token é o que autoriza a entrada de uma chave nova: liga o registo a uma decisão do administrador
(`admin-arquivo`). Sem ele, qualquer um podia registar réplicas falsas (um ataque Sybil), receber
chunks e deitá-los fora, estragando a durabilidade. Se um token for intercetado, o atacante pode
registar **uma** réplica com a sua própria chave e o id que quiser, antes da réplica legítima, que
depois é recusada (token já usado). O dano é limitado: o token é de uso único, expira em 10 minutos,
a réplica intrusa só recebe texto cifrado (nunca a master key), aparece em `/estado` e em
`replicas.txt` e o administrador pode removê-la com `/replica-remover` e gerar outro token. Como o
token viaja em `ws://` sem cifra, usar `wss://` (TLS) evitaria a interceção na rede.

**2. Porque é que a réplica assina o id e um prefixo junto com o nonce, e não só o nonce?**
O id liga a prova à identidade: a assinatura diz "eu, a réplica `<id>`, respondo a este desafio", e não
serve para autenticar outro id (o hub verifica a mensagem com o id do `OLA`; uma assinatura feita para
`r2` falha para `r1`). O prefixo `tpf-registo|` faz separação de domínio: a mesma chave pode vir a
assinar outras coisas (por exemplo, os desafios de posse do próximo sprint), e sem o prefixo um
atacante podia apresentar o nonce do registo como se fosse outro desafio e reutilizar a assinatura
obtida num protocolo no outro. Com o prefixo, uma assinatura de registo nunca é válida noutro
contexto, nem o contrário. O separador `|` evita ambiguidades na concatenação.

**3. Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?**
Sem isso há uma corrida *check-then-act*. Exemplo: a réplica A tem 140 KB livres e cada chunk precisa
de 66 KB + 64 KB de margem = 130 KB, por isso só cabe um. A thread da selagem sela o chunk X, lê 140 KB
livres e escolhe A; antes de reservar, a thread da rajada sela Y, também lê 140 KB e também escolhe A.
As duas reservam 66 KB e A fica com 8 KB livres, abaixo da margem; os dois `STORE` seguem, A aceita um
e recusa o outro com `QUOTA` (ou come a margem), e esse chunk perde uma ronda inteira (`ACK_TIMEOUT_MS`)
e pode acabar subreplicado. Na mesma secção, Y já vê 74 KB livres e escolhe outra réplica.

**4. Porque é que a durabilidade precisa de um mínimo absoluto (W_MIN) além da maioria de R? O que
muda com R = 5? Que risco se corre com W = 1 e quanto custaria exigir R confirmações?**
A maioria ⌊R/2⌋+1 é pequena com R pequeno: com R = 1 ou R = 2 seria 1 ou 2; com R = 1 o chunk ficava
`DURAVEL` com uma só cópia. W_MIN = 2 garante sempre pelo menos duas cópias independentes, ou seja,
tolera a perda de uma réplica, seja qual for o R configurado (`/config r` no próximo sprint). A
maioria faz o limiar crescer com R: com R = 5 são precisos max(2, 3) = 3 ACK. Com W = 1, um chunk
seria declarado durável com uma única cópia; se essa réplica (ou o seu disco) falhar antes das outras
confirmarem, a cópia replicada perde-se. Exigir R confirmações custaria latência (esperar sempre pela
réplica mais lenta) e disponibilidade: com uma réplica em baixo ou com menos de R vivas, nenhum chunk
ficava durável.

**5. Num sistema com vários escritores, a maioria dá consistência (quórum). Porque é que isso não é um
problema aqui?**
Os quóruns servem para que leituras e escritas concorrentes sobre a mesma chave se intersetem e se
veja sempre a versão mais recente. Aqui não há versões: cada chunk é imutável e identificado pelo
SHA-256 do seu conteúdo, por isso qualquer cópia com o hash certo **é** o chunk, e uma cópia errada é
detetada ao conferir o hash. Há um único escritor, o líder, que ordena tudo (LSN) e decide a colocação,
e o catálogo só existe nele; nunca há duas escritas conflituosas para o mesmo id. Basta uma cópia
válida para ler. A maioria é usada só como limiar de durabilidade (quantas cópias sobrevivem a
falhas), não para consistência.

**6. Qual é o efeito de α na distribuição? Com α = 0, o espaço livre ainda influencia a escolha?**
O peso de cada réplica é livre^α, e a probabilidade de ser a primeira escolha é livre^α / Σ livre^α.
Com α = 1 é proporcional ao espaço livre (8 MB recebe 4 vezes mais do que 2 MB); com α > 1 acentua a
preferência pelas réplicas maiores (α = 2: ~53 %, 3 %, 13 %, 30 %), o que equilibra mais depressa o
espaço livre mas concentra a carga; com α < 1 achata. Com α = 0 todas as candidatas são igualmente
prováveis (~25 % cada) e as pequenas enchem mais depressa em proporção. Mesmo assim o espaço livre
continua a contar, mas como filtro e não como peso: uma réplica com livre < tamanho + `MARGEM_BYTES`
deixa de ser candidata, e as reservas fazem-na sair da escolha quando enche.

**7. Porque é que a réplica só pode enviar ACK depois de gravar os ficheiros com ATOMIC_MOVE?**
O ACK é uma promessa: "tenho uma cópia completa e no disco". Se fosse enviado antes, uma falha logo a
seguir deixaria o líder a contar uma cópia que não existe ou está truncada, e o chunk podia ficar
`DURAVEL` com menos cópias reais do que W_MIN, arriscando a perda de dados. Gravar num temporário,
forçá-lo para o disco e só então movê-lo com `ATOMIC_MOVE` garante que um `<chunkId>.bin` ou não existe
ou está completo (nunca meio escrito com o nome final); assim o `INVENTARIO` e o cálculo de `usados`
depois de um reinício também ficam certos. O `.hdr` é gravado antes do `.bin`, por isso um `.bin`
tem sempre o seu cabeçalho.

**8. Porque é que o líder usa o id autenticado da ligação em vez do `<id>` escrito no ACK?**
O `<id>` da mensagem é só texto escolhido por quem a envia: uma réplica avariada ou maliciosa podia
escrever o id de outra (experiência 9) e fazer o líder contar cópias que não existem, inflacionando a
durabilidade. O id da ligação foi provado pelo desafio-resposta Ed25519 (o hub verificou que quem está
ligado tem a chave privada desse id), por isso é a única identidade em que se pode confiar. O líder
compara os dois e rejeita o ACK quando diferem, o que também apanha erros de programação. É o princípio
de autenticar o canal e não confiar no que o conteúdo afirma.

## Do E2-02 (sem alterações)

### Formato binário do chunk

O chunk aberto é selado quando o seu tamanho serializado (sem padding) chega a `CHUNK_MAX_BYTES`,
incluindo o registo que o fez chegar lá, ou quando passam `SELAGEM_MS` desde o seu primeiro registo.

| Offset | Bytes | Campo |
| --- | --- | --- |
| 0 | 4 | magia `TPFC` em ASCII |
| 4 | 1 | versão do formato, `1` |
| 5 | 4 | `n`, número de registos (`int`) |
| 9 | … | `n` registos, pela ordem dos LSN: `lsn` (8), `instante` (8), autor (4 + a), canal (4 + c), texto (4 + t) |
| … | … | padding: bytes `0x00` até o total ser múltiplo de `PAD_BYTES` |

### Cifra e formato do `.hdr`

```text
DEK     = HKDF-SHA256(master.key, salt, info = "tpf-chunk-v1"), 32 bytes
aad     = "tpf-v1" || keyVersion (4 bytes) || salt || nonce, com keyVersion = 1
.bin    = AES-256-GCM(DEK, nonce, chunk com padding, aad), com a tag de 128 bits no fim
chunkId = SHA-256 do .bin, em hexadecimal (minúsculas)
.hdr    = keyVersion;saltB64;nonceB64
```

### Abrir os chunks selados

```bash
mvn -q compile exec:java "-Dexec.args=abrir"
mvn -q compile exec:java "-Dexec.args=abrir <chunkId>"
```

O primeiro abre todos os chunks de `selados/` e confere cada um com o seu evento `SELADO` e com
`registos.log`; o segundo lista os registos de um chunk.
