# tpf-lider

Líder do arquivo: um `LeaderBot` em Java (JDA). Requer Java 17+ e Maven.

- **E2-01** — bot Discord com os 7 comandos e a validação dos argumentos e do papel `admin-arquivo`.
- **E2-02** — caminho de escrita local: LSN, `registos.log` com `fsync`, chunk aberto, selagem por tamanho
  ou tempo, cifra (HKDF + AES-256-GCM) e `selados/`.
- **E2-03** — hub pub/sub sobre WebSocket (`PubSubHub`), registo e autenticação das réplicas (token +
  Ed25519), heartbeats, colocação por rendezvous hashing ponderado, escrita replicada (`STORE`/`ACK`/
  `DURAVEL`) e catálogo.
- **E2-04 (este sprint)** — o sistema **mantém** as R cópias ao longo do tempo e os dados podem ser
  **recuperados** a partir das réplicas:
  - **`Reconciler`** — a cada `RECONCILIACAO_MS`: repõe as cópias perdidas quando uma réplica morre, remove
    as cópias em excesso quando uma réplica regressa (ou R diminui), verifica por **desafios de posse** que
    as réplicas guardam de facto os bytes e publica o **manifesto** (cópia cifrada e versionada do catálogo);
  - **recuperação parcial** (`/recuperar <de> <ate>`) — lê um intervalo de LSN só a partir das réplicas,
    verificando o hash antes de decifrar;
  - **recuperação total** (`Recovery.recuperarTudo`) — um líder novo, só com `master.key` e `replicas.txt`,
    reconstrói `catalogo.txt` e `registos.log` a partir dos manifestos e inventários das réplicas;
  - `/config r <n>` em execução, `/estado` com o manifesto e as contagens de cópias, a ferramenta
    **`ArquivoCheck`**, os ensaios 11(a)–(f) e as falhas injetadas 1–6.

As réplicas continuam a guardar apenas texto cifrado e **nunca decifram nada**. O projeto da réplica está
em [`../tpf-replica`](../tpf-replica/README.md); a documentação completa do épico (modelo de classes,
teoria, código e processos) está em [`../documentacao-E2.md`](../documentacao-E2.md) e
[`../documentacao-E2.html`](../documentacao-E2.html).

## No Discord

- Na aplicação do bot, em **Bot**, ativar o intent **Message Content**.
- Convidar o bot com os scopes `bot` e `applications.commands` e as permissões de ver canais, ler e enviar
  mensagens e **anexar ficheiros** (`/recuperar` envia um anexo quando há muitos registos).
- O servidor tem de ter o canal `#arquivo` e o papel `admin-arquivo`.

Copiar `bot.properties.example` para `bot.properties` e preencher `DISCORD_TOKEN` e `DISCORD_GUILD_ID` (ou
definir variáveis de ambiente com os mesmos nomes). O `bot.properties` está no `.gitignore`.

## Arrancar

Na pasta `tpf-lider`:

```bash
mvn compile exec:java                              # com Discord
mvn compile exec:java "-Dexec.args=consola"        # sem Discord, comandos pela consola
```

O **modo consola** usa os mesmos métodos do bot:

```text
registar <texto> | rajada <n> <intervalo-ms> | estado | recuperar <de> <ate> | config r <n>
replica-token | replica-remover <id> | sair
```

### Arranque normal ou recuperação total

| Ficheiros na pasta | Arranque |
| --- | --- |
| sem `master.key` | primeiro arranque: gera a `master.key` |
| `master.key` e `catalogo.txt` | normal: carrega o catálogo, `registos.log`, `desafios.txt` e a versão do manifesto |
| `master.key` e `replicas.txt`, **sem** `catalogo.txt` | **recuperação total** (o disco do líder perdeu-se): ver abaixo |

Nos dois casos o reconciliador só começa a reparar `MORTA_MS` depois do arranque: as réplicas registadas
começam `MORTA` e precisam desse tempo para voltar a ligar-se; sem esta espera, as primeiras a ligar
recebiam cópias de tudo e o excesso era apagado logo a seguir.

### Parâmetros

Todos com `-Dtpf.*` (no PowerShell, com aspas à volta de cada `-D`).

| Propriedade | Constante em `Wire` | Por omissão | |
| --- | --- | --- | --- |
| `tpf.chunkMax` / `tpf.pad` / `tpf.selagem` | `CHUNK_MAX_BYTES` / `PAD_BYTES` / `SELAGEM_MS` | 65536 / 4096 / 5000 | E2-02 |
| `tpf.porto` / `tpf.hb` | `PORTO` / `PERIODO_HB_MS` | 8765 / 2000 | E2-03 |
| `tpf.suspeita` / `tpf.morta` | `SUSPEITA_MS` / `MORTA_MS` | 6000 / 10000 | E2-03 |
| `tpf.r` / `tpf.wmin` | `R` (inicial) / `W_MIN` | 3 / 2 | E2-03 |
| `tpf.ackTimeout` / `tpf.maxRondas` | `ACK_TIMEOUT_MS` / `MAX_RONDAS` | 4000 / 3 | E2-03 (também o prazo de `DATA` e `POSSE`) |
| `tpf.margem` / `tpf.alfa` | `MARGEM_BYTES` / `ALFA` | 65536 / 1.0 | E2-03 |
| `tpf.tokenValidade`, `tpf.backoffMin`, `tpf.backoffMax` | | 600000, 1000, 30000 | E2-03 |
| `tpf.reconciliacao` | `RECONCILIACAO_MS` | 5000 | **E2-04** |
| `tpf.manifesto` | `MANIFESTO_MS` | **30000** (valor do grupo, ver abaixo) | **E2-04** |
| `tpf.esperaManifesto` | `ESPERA_MANIFESTO_MS` | 10000 | **E2-04** |
| `tpf.reparacoes` | `REPARACOES_POR_RONDA` | 20 | **E2-04** |
| — | `DESAFIOS_POR_CHUNK` / `DESAFIO_BYTES` | 8 / 1024 | **E2-04** |
| `tpf.inventario` | `INVENTARIO_MS` | 30000 | **E2-04**, acrescento do grupo (anti-entropia periódica) |
| `tpf.verificacoes` | `VERIFICACOES_POR_RONDA` | 1 | **E2-04**, acrescento do grupo (cópias lidas e verificadas por ronda; 0 desliga) |
| `tpf.falha` | `FALHA` | — | **E2-04**, falhas injetadas (secção 12) |

**Porque `MANIFESTO_MS` = 30 s.** O manifesto é publicado **logo que um chunk passa a `DURAVEL`** e, para
as outras alterações do catálogo (cópias reparadas, removidas, `INVENTARIO`), na ronda seguinte do
reconciliador (≤ 5 s). Cada réplica anuncia no `HB` a versão que guardou e o líder reenvia a versão atual
a quem estiver atrasado (por exemplo, uma réplica que acabou de voltar). Por isso `MANIFESTO_MS` só serve
de rede de segurança para um catálogo que não muda; 30 s mantém o custo baixo (o manifesto inteiro vai a
todas as réplicas: ~100 bytes por chunk, arredondado a `PAD_BYTES`, ou seja ~4 KB por cada 40 chunks) sem
deixar uma réplica muito tempo com uma versão antiga. Um valor menor não reduz a perda numa falha do
líder (essa depende da publicação imediata no `DURAVEL`); um valor maior só atrasa a correção de uma réplica
que tenha perdido o `manifesto.bin` sem o líder dar por isso.

`R` pode mudar em execução com `/config r <n>`: `Catalog`, `Replicador` e `Reconciler` leem o valor atual
(um `AtomicInteger` no `LeaderBot`). Um R com o qual nenhum chunk chegaria a `DURAVEL` (`max(W_MIN, ⌊R/2⌋+1)
> R`, por exemplo R = 1 com W_MIN = 2) é recusado.

## Comandos

| Comando | Argumentos | Só `admin-arquivo` | Neste sprint |
| --- | --- | --- | --- |
| `/registar` | `texto` | | regista e responde com o LSN |
| `/estado` | | | por réplica: estado, ocupação, chunks, **versão do manifesto**; totais `SELADO`/`DURAVEL`; **chunks com < R, = R e > R cópias**; **versão do manifesto publicada**; **reparações em curso**; desafios por usar |
| `/config r` | `n` (1–1000) | sim | **muda R em execução**; o reconciliador converge, reparando ou removendo cópias |
| `/recuperar` | `de`, `ate` | | **recupera o intervalo a partir das réplicas**: responde com os registos (num anexo, se forem muitos), as réplicas usadas, as falhas de integridade e os LSN em falta |
| `/replica-token` | | sim | token de uso único (resposta efémera) |
| `/replica-remover` | `id` | sim | revoga a chave, fecha a ligação; **as cópias saem do catálogo e o reconciliador repõe-nas** |
| `/rajada` | `n`, `intervalo-ms` | sim | injeta `n` registos sintéticos |

## Ficheiros do líder

| Ficheiro | Conteúdo |
| --- | --- |
| `master.key` | 32 bytes, gerados no primeiro arranque, só leitura para o dono. **Nunca sai do líder.** |
| `registos.log` | `lsn;instante;autor;canal;texto(Base64)` |
| `eventos-lider.txt` | `instante;EVENTO;detalhe` |
| `selados/<chunkId>.bin` / `.hdr` | chunk cifrado e `keyVersion;salt;nonce` |
| `catalogo.txt` | `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` |
| `replicas.txt` | `id;chavePublicaB64` |
| `desafios.txt` | **E2-04.** `chunkId;inicio;comprimento;nonce;esperado`, os desafios de posse por usar |
| `manifesto-versao.txt` | **E2-04.** A versão do último manifesto publicado |
| `registos.log.antes-recuperacao` | **E2-04.** Cópia de um `registos.log` antigo substituído por uma recuperação total |
| `relatorio-arquivocheck.txt` | **E2-04.** O último relatório do `ArquivoCheck` |

Todos estão no `.gitignore`. `catalogo.txt`, `replicas.txt`, `desafios.txt`, `manifesto-versao.txt` e (na
recuperação total) `registos.log` são reescritos de forma atómica (temporário com `force` + `ATOMIC_MOVE`),
cada um com o seu temporário.

## Protocolo

Mensagens de texto, campos separados por `;`, bytes em Base64. Cada mensagem é um record em `Wire` com
`encode()` e `decode(String)`; `Wire.java` é o mesmo ficheiro nos dois projetos (o teste `WireTest` confere).

| Tópico | Quem publica | Quem subscreve | Uso neste sprint |
| --- | --- | --- | --- |
| `tpf-r-<id>` | líder | réplica `<id>` | `STORE` (escrita e reparação), `FETCH`, `DELETE`, `MANIFESTO`, `POSSE?`, `INVENTARIO?` dirigido |
| `tpf-ctl` | líder | todas as réplicas | difusões `MANIFESTO?` e `INVENTARIO?` (recuperação total) |
| `tpf-lider` | réplicas | líder | `HB`, `ACK`, `INVENTARIO`, `DATA`, `MANIFESTO` (resposta), `POSSE` |

```
HB;<replica>;<usados>;<quota>;<versaoManifesto>                          réplica → tpf-lider
STORE;<chunkId>;<hdrB64>;<binB64>                                         líder → tpf-r-<id>
ACK;<replica>;<chunkId>;<sha256>                                          réplica → tpf-lider
FETCH;<pedido>;<chunkId>                                                  líder → tpf-r-<id>
DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>    réplica → tpf-lider
DELETE;<chunkId>                                                          líder → tpf-r-<id>
MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>         líder → tpf-r-<id> | réplica → tpf-lider
MANIFESTO?;<pedido>                                                       líder → tpf-ctl
INVENTARIO?;<pedido>                                                      líder → tpf-r-<id> | tpf-ctl
INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...                 réplica → tpf-lider
POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>                  líder → tpf-r-<id>
POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>                         réplica → tpf-lider
```

- `<pedido>` é gerado pelo líder (`f7` para `FETCH`, `p3` para `POSSE?`, `i12` para `INVENTARIO?`, `m1` e
  `r2` na recuperação total); serve para associar a resposta e descartar respostas atrasadas
  (`DATA-IGNORADO`, `POSSE-IGNORADA`). O `INVENTARIO` espontâneo, depois de cada ligação, leva o pedido `0`.
- O `<replica>` de cada resposta tem de ser o **id autenticado da ligação** que a entregou; senão é
  descartada com `ERRO` (no `ACK`, `ACK-REJEITADO … id-difere`). O `MANIFESTO` não tem esse campo: o líder
  usa o id da ligação.
- O registo, a autenticação (`OLA`/`DESAFIO`/`PROVA`/`OK`), `SUB`/`PUB` e os códigos de fecho 4000–4004
  são os do E2-03 (ver a documentação do épico).

## Manifesto

```text
texto     = TPFM;1;<versao>;<r>;<n>\n            magia, formato, versão do manifesto, R, nº de linhas
            <n linhas de catalogo.txt>\n
            0x00 … até um múltiplo de PAD_BYTES     (o tamanho exato do catálogo não sai do líder)
cifrado   = ChunkCrypto.seal(texto)                 mesmo HKDF, AES-256-GCM e aad dos chunks
chunkId   = SHA-256(cifrado)
mensagem  = MANIFESTO;<versao>;<chunkId>;1;<salt>;<nonce>;<cifrado>
```

- A **versão** é um inteiro crescente persistido em `manifesto-versao.txt` antes de o manifesto ser enviado
  (uma versão nunca é usada para dois conteúdos). Depois de uma recuperação total, a seguinte é superior à
  mais alta recuperada; e o líder nunca publica uma versão menor ou igual à maior que viu anunciada num `HB`.
- A versão vai **também dentro do texto cifrado**: um manifesto cuja versão interna difere da anunciada é
  rejeitado (`versao-adulterada`), por isso uma réplica não consegue fazer passar a v1 por v9.
- A magia `TPFM` impede que um chunk de registos (também autenticado pela MK) seja aceite como manifesto.
- A réplica guarda-o em `manifesto.bin` só se a versão for superior e o hash coincidir; anuncia a versão no `HB`.

## Reconciliador (`Reconciler`)

`ronda()` corre a cada `RECONCILIACAO_MS` num `ScheduledExecutorService` próprio (thread `reconciliador`),
por esta ordem:

1. **`repararSubreplicados()`** — para cada chunk sem `STORE` pendente, conta as cópias em réplicas não
   `MORTA` (`VIVA` e `SUSPEITA`; com a falha 4, só `VIVA`). Com menos de R: `SUBREPLICADO` (só quando a
   contagem muda), fila de prioridade (menos cópias primeiro), no máximo `REPARACOES_POR_RONDA`; bytes de
   `selados/` (origem `lider`) ou por `FETCH` a uma réplica viva, com o **hash verificado** (e a tag GCM)
   antes de os reenviar (origem = réplica); destinos com `reserveAndChoose`, excluindo as réplicas que já
   têm o chunk no catálogo; `STORE`; `REPARACAO;<chunkId>;<origem>;<destino>`. O `ACK` segue o caminho do
   E2-03 (`Replicador.onAck`) e acrescenta a réplica ao catálogo.
2. **`removerExcesso()`** — mais de R cópias não `MORTA`: `EXCESSO`, `DELETE` às réplicas com **menos espaço
   livre** até restarem R, `REMOVIDO;<chunkId>;<replica>;excesso`.
3. **`desafiarPosse()`** — um `POSSE?` por ronda, a uma réplica `VIVA` e a um chunk ao acaso, com um desafio
   de `desafios.txt` ainda não usado (retirado do ficheiro antes de ser enviado). Resposta errada, ou nenhuma
   resposta ao fim de `ACK_TIMEOUT_MS` **de uma réplica que continuou a enviar heartbeats depois do desafio**:
   `POSSE_FALHOU;<chunkId>;<replica>;<motivo>`, a cópia sai do catálogo (é reparada na ronda seguinte) e a
   réplica recebe `DELETE` (para a cópia não voltar a entrar pelo `INVENTARIO`). Se a réplica não enviou
   nenhum `HB` desde o desafio, está parada ou sem rede: é uma questão de disponibilidade, que é do detetor
   de falhas, e não de posse, por isso a cópia fica (`POSSE-INCONCLUSIVA`). Sem esta distinção, uma réplica
   que só reinicia ou perde a rede durante um desafio perdia a cópia e era reparada, ao contrário da regra
   "uma réplica `SUSPEITA` não provoca reparações" — o ensaio da falha 4 mostrou-o (uma reparação no próprio
   controlo). Uma resposta certa que chegue depois do prazo continua a provar a posse. Os 8 desafios de cada
   chunk são calculados na selagem, sobre intervalos aleatórios de 1 KB.
3b. **`verificarConteudo()`** (acrescento do grupo) — lê por inteiro `VERIFICACOES_POR_RONDA` cópias (1 por
   omissão), **em rotação** por todas as cópias de réplicas `VIVA`, com `FETCH` à réplica em causa, e confere
   o hash e a tag GCM (`Recovery.verificarCopia`). Uma cópia adulterada dá `INTEGRIDADE`, sai do catálogo,
   recebe `DELETE` e é reparada na ronda seguinte. Cada cópia é verificada pelo menos uma vez a cada N rondas
   (N = número de cópias). Foi acrescentado depois do ensaio 11(f): os desafios de posse cobrem só 8 × 1 KB de
   cada chunk e, numa das execuções, um único byte alterado em B ficou por detetar durante os três minutos
   (o catálogo continuava a contar 3 cópias quando só havia 2 válidas). O custo é um `FETCH` (≤ 64 KB) por
   ronda.
4. **`publicarManifesto()`** — se o catálogo mudou desde o último manifesto, ou se passaram `MANIFESTO_MS`:
   serializa, cifra, incrementa a versão, envia a todas as réplicas não `MORTA`, `MANIFESTO;<versao>`. Sem
   alterações, reenvia a versão atual (`MANIFESTO-REENVIO`) às réplicas vivas que ainda anunciam uma mais
   antiga. Além da ronda, o manifesto é publicado **logo que um chunk passa a `DURAVEL`** (o `Replicador`
   avisa o reconciliador, que o publica na sua thread). Na primeira versão só se publicava na ronda seguinte,
   e o ensaio 11(e) mostrou o problema: um chunk já `DURAVEL` mas ainda fora do último manifesto foi visto
   como "desconhecido" na recuperação total e apagado das réplicas, o que alargava a janela de durabilidade
   em até `RECONCILIACAO_MS`.
5. **`pedirInventarios()`** (acrescento do grupo) — a cada `INVENTARIO_MS`, `INVENTARIO?` dirigido a cada
   réplica viva. Sem isto, um `.bin` apagado numa réplica que continua a funcionar só seria descoberto por
   um desafio de posse (por amostragem) ou numa leitura.

**`onInventario(replica, chunkIds)`**, em cada `INVENTARIO`: chunk conhecido que a réplica tem e que não
estava no catálogo → acrescentado (`novas-copias`); chunk desconhecido → `DELETE` e
`REMOVIDO;…;desconhecido`; chunk que o catálogo dizia estar na réplica e que ela já não tem → retirado
(`EM-FALTA`; numa resposta a `INVENTARIO?` só conta o que o catálogo dizia **no momento do pedido**, para um
`ACK` que chegue depois não ser confundido com uma falta); a réplica estava `MORTA` → `REGRESSO`.

## Recuperação (`Recovery`)

### Parcial: `/recuperar <de> <ate>` → `recuperar(lsnDe, lsnAte)`

1. Catálogo → chunks que cobrem `[de, ate]` (`chunksEntre`).
2. `pedirChunk(chunkId)`: réplicas não `MORTA` com o chunk, ordenadas pelo **tempo de resposta dos últimos
   heartbeats** (`HeartbeatMonitor.atrasoMedio`: média exponencial de quanto cada `HB` chegou depois do
   esperado; `VIVA` antes de `SUSPEITA`); `FETCH` à primeira e espera `DATA` até `ACK_TIMEOUT_MS`;
   **`SHA-256(dados) = chunkId` antes de decifrar**, só depois `ChunkCrypto.open` (versão da chave, `aad`,
   tag GCM). Hash ou autenticação falhados: `INTEGRIDADE;<chunkId>;<replica>;<motivo>`, a cópia sai do
   catálogo e recebe `DELETE` (o reconciliador repõe-na) e tenta-se a seguinte. Sem resposta: a seguinte,
   sem `INTEGRIDADE`.
3. Desserializa (`Chunk.ler`), filtra o intervalo e devolve **ordenado por LSN**.
4. Sem nenhuma cópia válida: `ERRO` e os LSN em falta na resposta. Os LSN ainda não selados (no chunk
   aberto) também são indicados.

**Não lê `selados/` nem `registos.log`.** No Discord a resposta é adiada (`deferReply`) e o trabalho corre na
thread `recuperacao`; com muitos registos vão num anexo `recuperados-<de>-<ate>.txt`.

### Total: `recuperarTudo()`

No arranque com `master.key` e `replicas.txt` e **sem** `catalogo.txt`:

1. O hub aceita as réplicas de `replicas.txt` (autenticação do E2-03). Os `INVENTARIO` espontâneos são
   ignorados até haver catálogo (senão todos os chunks seriam "desconhecidos" e apagados).
2. `MANIFESTO?` em `tpf-ctl`, repetido a cada segundo durante `ESPERA_MANIFESTO_MS` (as réplicas voltam a
   ligar-se com backoff), uma resposta por réplica e manifesto (`MANIFESTO-RECEBIDO`).
3. Os manifestos são abertos **do de versão mais alta para o mais baixo**: hash antes de decifrar, tag GCM
   com a MK, magia `TPFM`, versão interna = anunciada. **Aceita-se a versão mais alta que autentica**
   (`MANIFESTO-ESCOLHIDO`); os outros ficam em `MANIFESTO-IGNORADO` com o motivo (`antigo`, `nao-autentica`,
   `versao-adulterada`, `hash-difere`, `formato`). Com a falha 5 aceita-se o primeiro que autentica.
4. Catálogo reconstruído (`deManifesto`, ainda sem gravar); `INVENTARIO?` em `tpf-ctl` e `onInventario` de
   cada resposta, para as alterações posteriores à versão do manifesto.
5. `pedirChunk` de **todos** os chunks (e os desafios de posse são calculados de novo para cada um).
6. `registos.log` (o antigo, se existir, fica em `registos.log.antes-recuperacao`) e `catalogo.txt`
   reescritos de forma atómica; a numeração continua no LSN seguinte ao último recuperado; um LSN de um
   chunk catalogado sem nenhuma cópia válida fica como registo `(perdido)`, para não haver saltos.
7. `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`; o reconciliador começa (o excesso é removido e é publicado um
   manifesto de versão superior).

Se nenhum manifesto autenticar, o arranque é **recusado** e `catalogo.txt` não é criado (a recuperação pode
repetir-se). Perdem-se os registos do chunk aberto e os selados ainda sem `DURAVEL` (janela de durabilidade
`SELAGEM_MS + ACK_TIMEOUT_MS` ≈ 9 s, mais o tempo de publicar o manifesto, que é imediato).

## `ArquivoCheck`

```bash
mvn -q compile exec:java "-Dexec.mainClass=tpf.ArquivoCheck" "-Dexec.args=. ../tpf-replica/dados-A ../tpf-replica/dados-B ../tpf-replica/dados-C ../tpf-replica/dados-D falhas.txt"
# ou, depois de compilar: java -cp target/classes tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
```

Lê só ficheiros e escreve o relatório na consola e em `relatorio-arquivocheck.txt`. Antes de apagar o disco
do líder num ensaio, copiar `registos.log` e `eventos-lider.txt` para `<pastaLider>/referencia/`: é a
**execução de referência** da secção 1. `falhas.txt` tem linhas `<replica>;<instante em ms>` (em PowerShell:
`"A;$([DateTimeOffset]::Now.ToUnixTimeMilliseconds())" | Add-Content falhas.txt` antes de terminar a réplica).

| Secção | Conteúdo |
| --- | --- |
| 1. Durabilidade | LSN da referência que faltam no `registos.log` final: nunca selados, selados sem `DURAVEL` e **duráveis perdidos**; tempo de um registo até `DURAVEL` (médio/máximo) |
| 2. Replicação final | Por chunk, as réplicas que o têm de facto (hash verificado e `.hdr` presente) comparadas com o catálogo; chunks com < R, = R e > R cópias; ficheiros corrompidos e chunks fora do catálogo |
| 3. Ocupação | Por réplica: usados, quota (do evento `ARRANQUE`), %, `STORE` recusados por `QUOTA`; desvio-padrão das percentagens; volume selado até ao 1.º `SUBREPLICADO` |
| 4. Reparações | Por linha de `falhas.txt`: `MORTA`, 1.ª `REPARACAO`, último `ACK` das reparações, chunks reparados, regresso e cópias removidas por excesso; convergência depois de cada `/config r` |
| 5. Zero-knowledge | Nenhum ficheiro das pastas das réplicas contém uma janela de 9 bytes (texto com mais de 8 caracteres) dos textos, autores ou canais de `registos.log` |
| 6. Integridade | `INTEGRIDADE`, `POSSE_FALHOU` e `EM-FALTA` por réplica, e os desafios respondidos corretamente |

## Eventos do líder (novos neste sprint)

```text
SUSPEITA;<id>   MORTA;<id>   REGRESSO;<id>;chunks=<n>          (além de ESTADO;<id> <antigo> -> <novo>)
SUBREPLICADO;<chunkId> <n>/<R>                                    (só quando a contagem muda)
REPARACAO;<chunkId>;<origem>;<destino>                            origem: lider (selados/) ou a réplica do FETCH
EXCESSO;<chunkId>;<n>/<R>          REMOVIDO;<chunkId>;<replica>;excesso|desconhecido
EM-FALTA;<chunkId>;<replica>       INVENTARIO;<id> <n> chunks;pedido=…;novas-copias=…;desconhecidos=…;em-falta=…
POSSE?;<chunkId> <replica>;pedido=…;restantes=…      POSSE;<chunkId> <replica> ok      DESAFIOS-ESGOTADOS
POSSE_FALHOU;<chunkId>;<replica>;resposta-errada|sem-resposta
POSSE-INCONCLUSIVA;<chunkId>;<replica>;…                         (sem resposta e sem HB desde o desafio)
VERIFICACAO;<chunkId> <replica> INTEGRIDADE|SEM_RESPOSTA         (verificação de conteúdo; OK não é registado)
MANIFESTO;<versao>;replicas=…;chunks=…;bytes=…       MANIFESTO-REENVIO;<versao>;<replica>
INTEGRIDADE;<chunkId>;<replica>;hash-difere|autenticacao      FETCH-SEM-RESPOSTA;<chunkId> <replica>
RECUPERAR;<de>-<ate>;registos=…;replicas=…;integridade=…;em-falta=…
RECUPERACAO;inicio  MANIFESTO-RECEBIDO;<v>;<replica>  MANIFESTO-ESCOLHIDO;<v>;<replica>;chunks=…
MANIFESTO-IGNORADO;<v>;<replica>;<motivo>             RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>
CONFIG;r=<n>;antes=<m>             RECONCILIADOR;…
```

## Concorrência

Neste sprint há quatro fontes de concorrência sobre o catálogo e o registo de réplicas: o **reconciliador**
(thread `reconciliador`), o processamento de **`ACK`/`INVENTARIO`/`POSSE`/`DATA`** nas threads do hub, a
**selagem** (threads `selagem` e `rajada`, com o monitor do `LeaderBot`) e a **recuperação** (thread
`recuperacao` de `/recuperar` e a thread do arranque em `recuperarTudo`). Continuam as do E2-03: JDA,
`estado-replicas` e `ack-timeout`.

| Estrutura partilhada | Threads | Sincronização |
| --- | --- | --- |
| caminho de escrita (`proximoLsn`, chunk aberto, `registos.log`, `selados/`) | JDA, rajada, selagem, arranque (recuperação total) | métodos `synchronized` do `LeaderBot` |
| `Catalog` (+ `catalogo.txt`) | selagem, hub (`ACK`, `INVENTARIO`, `POSSE`), reconciliador, recuperação, JDA | métodos `synchronized`; para fora saem cópias; `escolherExcesso` decide e retira na mesma secção |
| `ReplicaRegistry` / `HeartbeatMonitor` | hub (`HB`), selagem e reconciliador (`reserveAndChoose`), ack-timeout, estado-replicas, recuperação, JDA | métodos `synchronized`; escolha e reserva na mesma secção |
| rondas e reparações (`Replicador`) | selagem (`replicar`), hub (`onAck`), ack-timeout, reconciliador (`reparar`, `emCurso`) | métodos `synchronized`; `reparar` e `onAck` partilham o monitor |
| `Desafios` (+ `desafios.txt`) | selagem (`gerar`), reconciliador (`usar`), arranque | métodos `synchronized` (classe folha) |
| desafio pendente (`Reconciler`) | reconciliador, hub (`onPosse`), prazo | `AtomicReference` + `compareAndSet` (uma resposta e o prazo nunca o resolvem os dois) |
| pedidos de `INVENTARIO?` | reconciliador, hub | `ConcurrentHashMap` |
| pedidos de `FETCH` e manifestos recebidos (`Recovery`) | recuperação/reconciliador, hub (`onData`, `onManifesto`) | `ConcurrentHashMap` + `CompletableFuture`; lista sincronizada |
| versão do manifesto | reconciliador, hub (`observarVersao`), arranque | `AtomicLong`; `manifesto-versao.txt` gravado num método `synchronized` |
| hub: subscrições, tokens, ligações, `replicas.txt` | hub, Replicador/Reconciler/Recovery (`publish`), JDA | como no E2-03 |
| `eventos-lider.txt` | todas | monitor da classe `Eventos` (o último da ordem) |

**Ordem dos monitores** (sem ciclos): `LeaderBot → Replicador → Catalog → ReplicaRegistry →
HeartbeatMonitor → Eventos`; `Desafios` e `Eventos` são folhas. O `Reconciler` e o `Recovery` não têm um
monitor a proteger o catálogo e **nunca esperam pela rede (`FETCH`, `DATA`) com um monitor adquirido**.

**Como se evita que o reconciliador leia o catálogo a meio de um `ACK`.** `Catalog.confirmar` acrescenta a
cópia e muda o estado na mesma secção sincronizada, por isso nenhuma leitura vê metade. O reconciliador lê
cópias (`entradas()`), salta os chunks com `STORE` pendente — e verifica-o **antes** de contar as cópias,
porque o `Replicador` aplica o `ACK` ao catálogo antes de dar a ronda por concluída — e a decisão final de
reparar é tomada em `Replicador.reparar`, que volta a contar as cópias **no mesmo monitor de `onAck`**.
Sem isto, um `ACK` processado entre a leitura e a decisão fazia o reconciliador ver 2 cópias onde já há 3 e
enviar um `STORE` desnecessário (banda, quota e depois um `DELETE` do excesso). Um ensaio desta entrega
apanhou precisamente a primeira metade desta corrida (contar antes de verificar o pendente dava um
`SUBREPLICADO` falso nos registos, embora `reparar` já impedisse o `STORE`), que foi corrigida.

## Testes

```bash
mvn test
```

| Teste | O que confere |
| --- | --- |
| `ChunkCryptoTest`, `PlacementTest`, `ReplicaRegistryTest`, `CatalogTest`, `ReplicadorTest`, `PubSubHubTest` | E2-02 e E2-03 (ver a documentação do épico) |
| `WireTest` | **E2-04.** `encode`/`decode` de todas as mensagens, mensagens mal formadas recusadas, R válido, `Wire.java` igual nos dois projetos |
| `CatalogManutencaoTest` | **E2-04.** Manifesto ida e volta, um chunk de registos não passa por manifesto, só contam as cópias não `MORTA` (`SUSPEITA` conta), excesso das réplicas com menos espaço (também depois de `/config r 2`), `chunksEntre`, `restaurar` só grava no fim |
| `ReconcilerRecoveryTest` | **E2-04.** `SUSPEITA` não repara e `MORTA` repara a partir de `selados/`; regresso → excesso removido da réplica com menos espaço; `/config r 4` e `2`; `INVENTARIO` apaga desconhecidos e retira os em falta; desafio de posse certo e errado; desafio sem resposta só falha se a réplica continuou a enviar `HB`; verificação de conteúdo em rotação apanha um único byte alterado e a cópia é reposta; manifesto com versão crescente, reenvio a quem está atrasado; manifesto publicado logo no `DURAVEL`; reparação por `FETCH` verificado; `/recuperar` ordena, filtra e contorna uma cópia corrompida (`INTEGRIDADE`); sem resposta tenta a seguinte; cabeçalho alterado falha na autenticação; LSN em falta; `recuperarTudo` escolhe a versão mais alta que autentica (ignora a antiga, a forjada e a re-etiquetada), apaga o chunk desconhecido e reconstrói o log |

## Experiências (secção 11)

Todas foram executadas **na mesma máquina** (Windows 11, JDK 26, Java 17 de destino), com o líder em
modo consola e 4 réplicas reais **A, B, C, D com quotas 8, 2, 4 e 6 MB**, R = 3, α = 1 e os parâmetros por
omissão, salvo indicação em contrário. O orquestrador [`../ensaios/orq.js`](../ensaios/orq.js) (Node) arranca
os processos, envia os comandos pela consola do líder, provoca as falhas e corre o `ArquivoCheck`; as
falhas de processo são feitas terminando o `java.exe` do JDK (o equivalente a `kill -9`), e o `kill -STOP` /
`kill -CONT`, que não existem no Windows, pela falha de ensaio `pausa:<aposMs>:<duracaoMs>` da réplica. Os
relatórios, o `falhas.txt`, os eventos e um `resumo.txt` de cada ensaio estão em [`../ensaios/`](../ensaios/).

| Ensaio | Pasta | Resultado |
| --- | --- | --- |
| 11(a) Figura 4 | `ensaios/11a` | 90 registos em 15 s → 3 chunks (LSN 1–30, 31–60, 61–90). A terminada: `MORTA` +8,5 s, reparações para B (a única réplica sem os chunks) +11,8 s, reposto 3,3 s depois de `MORTA`. 5 registos e o líder L1 terminado antes de `SELAGEM_MS`. L2 só com `master.key` e `replicas.txt`; A volta com o manifesto antigo: `MANIFESTO-IGNORADO …;A;antigo`, `MANIFESTO-ESCOLHIDO` (o mais alto, de B/C/D), **`RECUPERADO;1;90;90`**, `EXCESSO 4/3` dos três chunks e `DELETE` em **B** (a de menos espaço livre). `ArquivoCheck`: **91–95 nunca selados, 0 duráveis perdidos**, 3 chunks com exatamente R cópias, 0 texto em claro |
| 11(b) colocação | `ensaios/11b-alfa0/1/2` | `/rajada 400 50` repetida até ao 1.º `SUBREPLICADO`, os três α em paralelo. Ver a tabela da secção 13 e a análise abaixo |
| 11(c) falha de réplica | `ensaios/11c` | Durante `/rajada 300 100`, A, C e D terminadas uma de cada vez e religadas 60 s depois. `MORTA` 8,4–9,9 s depois da falha, 1.ª `REPARACAO` 10,1–12,8 s, reposição 0,2–3,3 s depois de `MORTA`; 1, 8 e 15 chunks reparados (A tinha só 1 chunk quando foi terminada, 10 s depois do início); no regresso, `REGRESSO` e 1, 8 e 15 cópias removidas por excesso. Nenhuma escrita recusada, 900/900 registos, 21 chunks com exatamente R cópias |
| 11(d) alteração de R | `ensaios/11d` | 200 registos com `chunkMax` 4 KB (25 chunks, para a fração do passo seguinte ter significado). `/config r 2`: 25 remoções, convergência 3,2 s; `/config r 4`: 50 reparações, 8,4 s; `/config r 3`: 25 remoções, 4,5 s. Réplica E de 10 MB e mais 200 registos: E recebeu **21 de 25** chunks novos (84 %); com α = 1 e 5 réplicas a de maior espaço livre fica de fora de poucos chunks |
| 11(e) falha do líder | `ensaios/11e` | Líder terminado a meio de `/rajada 300 100`, disco apagado (só `master.key` e `replicas.txt`), novo arranque: **perderam-se 8 registos (LSN 201–208), exatamente os do chunk aberto**; nenhum selado sem `DURAVEL` naquele instante; 0 duráveis perdidos |
| 11(e) variante | `ensaios/11e` | O `manifesto.bin` de D trocado pela cópia guardada no início (v1) e D a ligar-se primeiro: `MANIFESTO-IGNORADO 1;D;antigo`, escolhida a v9; perdidos 48 (LSN 301–348), de novo só o chunk aberto |
| 11(f) adulteração | `ensaios/11f` | 900 registos (8 chunks); um byte alterado num `.bin` de B, dois `.bin` de C trocados, três de D apagados sem terminar D; `/recuperar 1 900` e 3 min. O `/recuperar` devolveu 900/900 (leu tudo de A). Trocados em C: `POSSE_FALHOU …;resposta-errada` +5,0 s e +24,1 s, reparados +10,0 s e +33,1 s; apagados em D: `EM-FALTA` pelo `INVENTARIO?` periódico +28,1 s, reparados +33,1 s; byte em B: `INTEGRIDADE` pela verificação de conteúdo +123,6 s, reparado +128,6 s. Recuperação total a seguir: `RECUPERADO;1;900;900`, **nenhum registo perdido**; no fim, 8 chunks com exatamente R cópias e 0 ficheiros corrompidos. Numa execução anterior (com o mesmo código de leitura) os chunks trocados foram apanhados por `INTEGRIDADE` na própria leitura do `/recuperar` (+0,0 s), porque desta vez C foi a primeira réplica a ser lida |

**Colocação (11(b)), ocupação ao longo do tempo:**

| α | aos 120 s (A / B / C / D) | aos 240 s | aos 360 s | no 1.º `SUBREPLICADO` |
| --- | --- | --- | --- | --- |
| 0 | 9 / 35 / 23 / 15 % | 21 / **85** / 37 / 30 % | 36 / **95** / 66 / 52 % | 52 / 95 / 98 / 74 % |
| 2 | 13 / 14 / 22 / 17 % | 28 / 32 / 42 / 37 % | 44 / 55 / 62 / 57 % | 73 / 95 / 98 / 97 % |

Com α = 0 todas as réplicas recebem o mesmo volume absoluto, por isso a de 2 MB (B) chega a 85 % aos 240 s
enquanto A está a 21 %. Com α = 2 a ocupação relativa sobe ao mesmo ritmo e o sistema guarda mais antes do
primeiro `SUBREPLICADO`. Com R = 3 e só 4 réplicas, cada chunk vai para 3 delas e α só decide qual fica de
fora: é por isso que mesmo com α = 2 B continua a receber muitos chunks e enche quase tão cedo.

## Falhas introduzidas (secção 12)

Cada uma ativa-se com `-Dtpf.falha=<nome>` (no líder ou na réplica) e repete o ensaio indicado; entre elas o
código correto é reposto simplesmente não passando a propriedade.

| Falha introduzida | Lado onde surgiu | Detetada por `ArquivoCheck`? | O que permitiu concluir |
| --- | --- | --- | --- |
| **1** Reserva de espaço desativada (`sem-reserva`), com `/rajada 200 0`, `chunkMax` 512 (um chunk por registo), `margem` 0 e quotas de 40 KB | Nas **réplicas** (`QUOTA`) e no líder (`SEM-ACK`, novas rondas) | **Sim**: secção 3, 302 `STORE` recusados por `QUOTA` (66/68/101/67) contra 0 no controlo; menos chunks com R cópias (11 contra 13) | Com réplicas lentas (`atraso:150`) o líder tem vários `STORE` em voo para a mesma réplica e, sem reserva, todos veem o mesmo espaço livre: sobreposição de quotas. Com `/rajada 200 10` e réplicas rápidas a falha **não se manifestou** (os `ACK` chegavam antes do chunk seguinte): a reserva protege a concorrência entre colocações, que em localhost é rara, mas real com rede lenta, reparações e escrita ao mesmo tempo |
| **2** `chunkId` sobre o texto em claro (`id-claro`) | **Réplicas**: recusam todos os `STORE` (`o SHA-256 do .bin difere do chunkId`) e todos os manifestos | **Sim**: secção 2, o chunk tem 0 cópias (< R) | O endereçamento por conteúdo só funciona sobre os bytes que a réplica guarda; o líder também deixa de conseguir abrir os seus chunks (`open` confere o hash). E o id passaria a permitir confirmar palpites sobre o conteúdo |
| **3** `ACK` antes de gravar e réplica terminada (`ack-antes` em D) | Líder: conta uma cópia que não existe | **Sim**: logo a seguir, secção 2 `catálogo sem cópia real em [D]` e < R cópias reais; no fim, depois de D ficar `MORTA` (reparação) e voltar (`EM-FALTA` pelo `INVENTARIO`), catálogo e pastas coincidem | O `ACK` é uma promessa: enviado antes da gravação, o chunk pode ser declarado `DURAVEL` com menos cópias reais do que `W_MIN`. A anti-entropia acaba por corrigir o catálogo |
| **4** Só contam as `VIVA` (`so-vivas`), com B suspensa 12 s (`pausa:45000:12000`) e `MORTA_MS` = 30 s, para B ficar só `SUSPEITA` | Líder: reparações desnecessárias | Indiretamente: 2 `REPARACAO` e 2 `REMOVIDO …;excesso` sem nenhuma `MORTA` (controlo: 0 e 0); o relatório final está certo (R cópias), porque o excesso foi removido | As cópias de uma réplica `SUSPEITA` têm de contar: senão cada soluço de 6 s custa uma cópia por chunk e, no regresso, uma remoção. Com 10 s de pausa B só fica `SUSPEITA` ~4 s e uma ronda de 5 s pode não cair lá dentro (aconteceu numa execução: 0 reparações nos dois casos); 12 s garante pelo menos uma ronda |
| **5** Primeiro manifesto aceite (`primeiro-manifesto`), com o manifesto v1 em D e D a ligar-se primeiro | Líder, na recuperação total | **Sim**: secção 1, **350 duráveis perdidos** (LSN 51–400) + 48 do chunk aberto | O catálogo da v1 só tinha 1 chunk: os outros apareceram nos `INVENTARIO` como desconhecidos e foram apagados das réplicas (21 `DELETE`). É exatamente o ataque de *rollback* que a escolha do máximo evita |
| **6** `nonce` fixo a zero (`nonce-zero`) | Nenhum (tudo funciona) | **Não**: 0 duráveis perdidos, R cópias, 0 texto em claro; só se vê no `.hdr` (`…;AAAAAAAAAAAAAAAA`) | O `ArquivoCheck` não procura nonces repetidos. Aqui a repetição não é catastrófica porque cada chunk tem uma DEK própria (o `salt` é aleatório): o par (chave, nonce) continua único. Com a MK usada diretamente, ou um `salt` também fixo, dois chunks com o mesmo nonce dariam o mesmo *keystream* (o XOR dos cifrados é o XOR dos textos) e permitiriam recuperar a chave de autenticação do GCM e forjar mensagens |

## Tabelas da secção 13

Valores medidos nas execuções finais (código desta entrega). Tempos em segundos.

| Métrica | Valor |
| --- | --- |
| Tempo de um registo até `DURAVEL` (médio / máximo, s) | **2,6 / 5,2** com chunks de 64 KB selados por tempo (11(a) 2,60/5,15; 11(b) 2,54–2,55/5,15; 11(c) 2,67/5,15); 0,16 / 0,39 com chunks de 4 KB (11(d)) |
| Volume guardado até ao primeiro `SUBREPLICADO`: α = 0 / 1 / 2 (MB) | **4,79 / 5,32 / 5,70** de dados (× 3 cópias: 14,4 / 16,0 / 17,1 MB dos 20 MB de quota) |
| Desvio-padrão da ocupação relativa no fim de 11(b): α = 0 / 1 / 2 (pontos percentuais) | **18,3 / 13,1 / 10,2** |
| Início da reparação após a falha de uma réplica (mínimo / médio / máximo, s) | **10,1 / 11,3 / 12,8** (11(a) e 11(c)), dentro da janela prevista: `MORTA_MS` depois do último HB (`MORTA` medido 8,4–9,9 s depois da falha) + até `RECONCILIACAO_MS` |
| Duração da reparação, de `MORTA` ao último `ACK` (s) | **0,2–3,3** (média 2,3): depende de onde cai a ronda seguinte; a transferência em si demora < 0,1 s |
| Convergência após `/config r` (2 / 4 / 3, s) | **3,2 / 8,4 / 4,5** |
| Parte dos chunks novos recebida pela réplica E em 11(d) (%) | **84 %** (21/25) |
| Chunks com número de cópias diferente de R no fim de cada ensaio | **0** em 11(a), (c), (d), (e), (f); em 11(b), 2 / 5 / 5 com menos de R, por construção (o ensaio para no primeiro `SUBREPLICADO`, com as réplicas cheias) |
| Ocorrências de texto em claro nas pastas das réplicas | **0** em todos os ensaios |

| Cenário (ensaio) | Escritas aceites durante a falha? | Menor número de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição sem intervenção? |
| --- | --- | --- | --- | --- | --- |
| Falha de uma réplica (c) | **Sim** (os chunks novos vão para as 3 restantes) | **2** (R − 1), durante ~10–13 s | **0** | Líder, por heartbeat: `MORTA` 8,4–9,9 s depois da falha | **Sim**: `REPARACAO` na ronda seguinte; no regresso, excesso removido |
| Perda do disco do líder (e) | **Não** (não há líder) | 3 (as réplicas estão intactas) | **8** (LSN 201–208), só o chunk aberto | O novo líder, no arranque, por não haver `catalogo.txt` | **Sim**, depois de o líder voltar a arrancar: `recuperarTudo` automático, `RECUPERADO;1;200;200` |
| Manifesto antigo numa réplica (e) | Não | 3 | **48** (só o chunk aberto); **350 duráveis + 48** com a falha 5 | O novo líder, ao abrir os manifestos: `MANIFESTO-IGNORADO 1;D;antigo` | **Sim** (a versão mais alta é escolhida sem intervenção) |
| Byte alterado (f) | Sim | 2 válidas (o catálogo contava 3 até à deteção) | **0** | Líder, pela verificação de conteúdo: `INTEGRIDADE` +123,6 s (+55 s noutra execução); os desafios de posse não o apanharam | **Sim**: reparado 5 s depois |
| Chunks trocados (f) | Sim | 2 | **0** | Líder, por desafio de posse: `POSSE_FALHOU` +5,0 s e +24,1 s (noutra execução, `INTEGRIDADE` na leitura do `/recuperar`, +0,0 s) | **Sim**: reparados +10,0 s e +33,1 s |
| Chunks apagados sem falha do processo (f) | Sim | 2 | **0** | Líder, pelo `INVENTARIO?` periódico: `EM-FALTA` +28,1 s (os três) | **Sim**: reparados +33,1 s |

## Critérios de aceitação

| Critério | Como se verifica |
| --- | --- |
| `SUSPEITA` não repara; `MORTA` → `SUBREPLICADO` e `REPARACAO` até R | `ReconcilerRecoveryTest.suspeitaNaoReparaMortaRepara`; falha 4 (controlo); 11(a), 11(c) |
| Reparação de `selados/` ou por `FETCH` verificado | eventos `REPARACAO;…;lider;…` e `…;<réplica>;…`; `reparacaoPorFetchVerificadoQuandoSeladosNaoTem` |
| Regresso → `INVENTARIO`; excesso removido das de menos espaço; desconhecidos apagados | 11(a) (`DELETE` em B), 11(c); `regressoRemoveOExcessoDaReplicaComMenosEspaco`, `inventarioApagaDesconhecidosERetiraOsEmFalta` |
| `.bin` alterado detetado (`POSSE_FALHOU`/`INTEGRIDADE`) e reposto | 11(f); `verificacaoDeConteudoApanhaUmByteAlteradoEmRotacao`, `desafiosDePosseCertoEErrado`, `recuperarOrdenaFiltraEContornaUmaCopiaCorrompida` |
| Réplica guarda só o manifesto mais alto, atómico, e anuncia-o no `HB` | `ArmazemManutencaoTest.manifestoSoComVersaoSuperiorEPersistido`; `/estado` (versão por réplica) |
| `/recuperar` exato, ordenado, sem `selados/` nem `registos.log`; cópia corrompida contornada com `INTEGRIDADE` | 11(f); `recuperarOrdenaFiltraEContornaUmaCopiaCorrompida` (sem `selados/`) |
| Hash verificado antes de decifrar (chunks e manifestos) | `Recovery.pedirChunk`, `Recovery.abrirManifesto`; `cabecalhoAlteradoFalhaNaAutenticacao` |
| Reconstrução de `catalogo.txt` e `registos.log` só com `master.key` e `replicas.txt`; `RECUPERADO`; LSN seguinte | 11(a), 11(e), 11(f); `recuperarTudoEscolheAVersaoMaisAltaQueAutentica` |
| Manifesto antigo → versão mais alta; com a falha 5 aceita o antigo e o efeito é visível | 11(e) variante e falha 5 (350 duráveis perdidos) |
| `/config r <n>` converge sozinho | 11(d); `configRConvergeParaONovoValor` |
| `ArquivoCheck` com 6 secções; 0 duráveis perdidos e 0 texto em claro na execução final | todos os relatórios em `ensaios/` |
| Experiências 1–8 executadas e tabelas preenchidas | secções acima |

## Questões de reflexão

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se
só existissem os chunks?**
Cada réplica tem um subconjunto diferente de chunks opacos: não sabe que registos contêm, a que LSN
correspondem, nem quantos chunks existem no total. O catálogo é o mapa: que chunks existem, que intervalo de
LSN cobre cada um e onde estão as cópias. Só com os chunks seria preciso pedir tudo a todas as réplicas,
decifrar tudo para descobrir os LSN, e nunca se saberia se falta algum chunk (um intervalo de LSN em falta
seria indistinguível de um que nunca existiu, e um chunk perdido em todas as réplicas desapareceria sem
deixar rasto). Também não se saberia que cópias estão em excesso ou em falta, por isso não haveria
manutenção de R. É por isso que o catálogo é tão crítico como a master key e é replicado como manifesto em
**todas** as réplicas.

**2. Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é que v1 é
ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?**
A cópia de c1 que A traz é **válida**: o `chunkId` é o hash do texto cifrado, por isso uma cópia antiga de
c1 é exatamente c1. O `INVENTARIO` de A faz o novo líder acrescentar A às cópias de c1, que fica com 4; na
ronda seguinte há `EXCESSO` e o líder apaga a cópia da réplica com menos espaço livre (B). O manifesto v1 é
ignorado porque o líder aceita a **versão mais alta que autentica** e v2 (das outras réplicas) é mais alta.
Uma réplica não consegue forjar um manifesto porque ele vai cifrado com AES-GCM com uma chave derivada da
master key, que só o líder tem: qualquer alteração faz falhar a tag. Também não consegue re-etiquetar um
manifesto antigo com uma versão maior, porque a versão vai dentro do texto cifrado e o líder confere-a com a
anunciada. O que uma réplica consegue é devolver um manifesto antigo **verdadeiro** — e é por isso que se
escolhe o máximo entre todas as respostas e não a primeira (ensaio 11(e) e falha 5: com a falha 5, a recuperação aceitou o manifesto v1 que D devolveu primeiro e **perderam-se 350 registos duráveis** (LSN 51–400): os chunks que não estavam na v1 apareceram nos `INVENTARIO` como desconhecidos e foram apagados).

No ensaio 11(a) aconteceu exatamente isto: A voltou com um manifesto antigo (`MANIFESTO-IGNORADO …;A;antigo`), o novo líder escolheu a versão mais alta de B/C/D, recuperou os LSN 1–90 e, com os três chunks de A a contar outra vez, removeu o excesso de **B** (`EXCESSO 4/3` e `DELETE` em B nos três chunks).

**3. Que informação dá o manifesto v3 a uma réplica que o guarda?**
Praticamente nenhuma: o manifesto é texto cifrado com uma DEK derivada da master key, e a réplica não tem a
chave. Vê o tamanho (arredondado a `PAD_BYTES`, por isso só uma ordem de grandeza do número de chunks), a
versão (quantas vezes o catálogo mudou) e o `salt`/`nonce`. Não vê que chunks existem, que LSN cobrem nem
que outras réplicas os guardam — nem consegue verificar a autenticidade do manifesto, só que o hash
coincide com o `chunkId`. É o modelo zero-knowledge: a réplica guarda e serve, sem ler.

**4. Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.**
Porque a réplica tem de poder verificar sem a chave que guarda os bytes certos: só consegue calcular o hash
do que tem, que é o texto cifrado. Com a Falha 2 (`chunkId` = hash do texto em claro), as réplicas
recusaram todos os `STORE` (o SHA-256 dos bytes recebidos difere do `chunkId`): as três réplicas recusaram o `STORE` e o chunk ficou com 0 cópias, sempre `SELADO`, o que o `ArquivoCheck` mostra como < R. Além disso, um id
sobre o texto em claro seria determinístico para o mesmo conteúdo, e quem o vê (réplica ou rede) poderia
confirmar palpites ("este chunk contém este texto?") calculando o hash do palpite, o que quebra o
zero-knowledge. Com o hash do cifrado, como o `salt` e o `nonce` são aleatórios, o mesmo conteúdo dá ids
diferentes e o id nada revela.

**5. Mostrar no código onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como
`recuperarTudo` escolhe a versão mais alta.**
- `aad`: `ChunkCrypto.aad(keyVersion, salt, nonce)` — `"tpf-v1" || keyVersion (4 bytes) || salt || nonce`,
  passado a `Cipher.updateAAD` em `seal` e em `open`.
- Hash antes de decifrar: `Recovery.pedirChunk` calcula `ChunkCrypto.sha256Hex(data.dados())` e compara com
  o `chunkId` **antes** de construir o `Sealed` e chamar `crypto.open`; o mesmo em `Recovery.abrirManifesto`
  para os manifestos; e `ChunkCrypto.open` começa também pelo hash.
- Versão mais alta: `Recovery.recuperarTudo` ordena os manifestos recebidos por versão decrescente
  (`ordem.sort(Comparator.comparingLong(... versao()).reversed())`) e aceita o primeiro que `abrirManifesto`
  autentica (hash, GCM, magia `TPFM`, versão interna = anunciada); com a falha 5 não ordena.

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?**
Se lesse a meio, podia ver a cópia sem o estado, ou contar 2 cópias quando o `ACK` da 3.ª já estava a ser
aplicado, e decidir reparar um chunk que já tem R cópias: um `STORE` desnecessário (banda, quota) e, na
ronda seguinte, um `EXCESSO` com `DELETE`. Evita-se em três camadas: `Catalog.confirmar` é atómico (monitor
do catálogo); o reconciliador salta os chunks com `STORE` pendente e verifica-o **antes** de contar (o
`Replicador` aplica o `ACK` ao catálogo antes de concluir a ronda); e a decisão final é tomada em
`Replicador.reparar`, que volta a contar as cópias no **mesmo monitor de `onAck`**. Os ensaios apanharam a
versão inicial, que contava antes de verificar o pendente: no 11(b) apareceu um `SUBREPLICADO 2/3` logo a seguir a `REPLICADO 3/3` do mesmo chunk. O `STORE` já não saía (`reparar` voltava a contar e via 3 cópias), mas o evento era falso e interrompia o ensaio; foi corrigido verificando `emCurso` antes de contar.

**7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? Comparar com a Falha 4.**
Porque o detetor de falhas não é fiável: uma réplica que reinicia, tem a rede lenta ou está momentaneamente
sobrecarregada deixa de enviar heartbeats durante uns segundos sem ter perdido nada. Se as suas cópias
deixassem de contar logo, cada soluço provocava a cópia de todos os seus chunks para outras réplicas e,
quando ela voltasse, a remoção do excesso: tráfego e trabalho inúteis, que num sistema de portáteis de
alunos aconteceriam a toda a hora. Só `MORTA` repara; o custo é que durante a janela de reparação os chunks
dessa réplica têm R − 1 cópias. Na Falha 4: com B suspensa 12 s e `MORTA_MS` = 30 s, o controlo (só contam as não MORTA) fez **0 reparações**, enquanto a versão que só conta as `VIVA` fez **2 reparações** enquanto B estava `SUSPEITA` e, quando B voltou, **2 remoções por excesso** — trabalho e tráfego inúteis, sem B alguma vez ter chegado a `MORTA`. Os ensaios mostraram também o outro lado da mesma regra: um desafio de posse enviado a uma réplica que fica parada logo a seguir expirava e retirava-lhe a cópia, o que reparava uma réplica apenas `SUSPEITA`; por isso um desafio sem resposta só dá `POSSE_FALHOU` se a réplica continuou a enviar heartbeats.

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`?**
Na primeira parte, **8 registos** (LSN 201–208); na variante com o manifesto antigo, **48** (LSN 301–348). Em ambos os casos são **exatamente os do chunk aberto**: no instante da falha não havia nenhum chunk selado à espera de `ACK` (em localhost o `ACK` chega em ~30 ms, por isso a parte "à espera de ACK" da janela é quase sempre vazia). A janela de durabilidade é `SELAGEM_MS + ACK_TIMEOUT_MS` ≈ 9 s; com 10 registos/s, um registo pode ficar até 5 s no chunk aberto, por isso perdem-se no máximo ~50 registos mais, raramente, os de um chunk ainda sem `ACK`. Na primeira versão do código perdeu-se também um chunk **já `DURAVEL`** que ainda não estava no último manifesto (era publicado só na ronda seguinte): a recuperação via-o como desconhecido e apagava-o. Depois de o manifesto passar a ser publicado logo no `DURAVEL`, as perdas coincidem com a janela prevista.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
Pré-calculados porque é na selagem que o líder tem os bytes; depois, para calcular a resposta esperada, teria
de os guardar (o que anula a vantagem de os distribuir) ou de os pedir a uma réplica (que pode ser a
desonesta). Guardar 8 desafios por chunk custa ~150 bytes cada. Não podem ser reutilizados porque, uma vez
respondido, um desafio (nonce + intervalo + resposta) fica conhecido da réplica: uma réplica que guardasse as
respostas já dadas podia apagar o chunk e continuar a responder ao mesmo desafio. Com um nonce novo e um
intervalo desconhecido até ao pedido, a única forma de responder é ter os bytes. A contrapartida é que os
desafios se esgotam (8 por chunk) e que a amostragem é parcial: 8 × 1 KB de um chunk de ~28–64 KB raramente
apanham um único byte alterado — no 11(f) nunca o apanharam; foi a leitura completa (`INTEGRIDADE`, primeiro
numa leitura do `/recuperar`, depois pela verificação de conteúdo que o grupo acrescentou por causa disto) —,
mas apanham um chunk apagado ou trocado (o 11(f) teve `POSSE_FALHOU` para os dois chunks trocados em C).
Uma réplica que guarde só o hash de cada chunk não passa: o nonce é novo e o intervalo só é conhecido no
pedido. Um desafio sem resposta só conta como falha se a réplica continuou a enviar heartbeats; se não
enviou nenhum, está indisponível, e isso é decidido pelo detetor de falhas (`POSSE-INCONCLUSIVA`).

**10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de
candidatos que partilhem a master key?**
Com vários candidatos (por exemplo eleitos com Raft, como nas fichas anteriores) seria possível continuar a
aceitar escritas e servir leituras com o líder em baixo, mas: (1) a master key passa a existir em várias
máquinas, o que multiplica a superfície de ataque — basta comprometer uma para perder o zero-knowledge de
tudo, e não há rotação da chave neste trabalho; (2) é preciso replicar de forma consistente o estado do
líder (LSN, chunk aberto, catálogo, versão do manifesto, desafios), senão dois líderes podem atribuir o mesmo
LSN, publicar manifestos com a mesma versão e conteúdos diferentes ou apagar o que o outro escreveu — é
preciso consenso e *fencing* (por exemplo um termo/época no manifesto); (3) as réplicas teriam de saber
qual dos líderes é o legítimo (autenticar o líder e não só as réplicas). Uma alternativa seria partilhar a
master key por *secret sharing* (k de n), mas isso está fora do âmbito deste trabalho.

## Do E2-02 (sem alterações)

### Formato binário do chunk

| Offset | Bytes | Campo |
| --- | --- | --- |
| 0 | 4 | magia `TPFC` em ASCII |
| 4 | 1 | versão do formato, `1` |
| 5 | 4 | `n`, número de registos (`int`) |
| 9 | … | `n` registos: `lsn` (8), `instante` (8), autor (4 + a), canal (4 + c), texto (4 + t) |
| … | … | padding: bytes `0x00` até o total ser múltiplo de `PAD_BYTES` |

### Cifra e formato do `.hdr`

```text
DEK     = HKDF-SHA256(master.key, salt, info = "tpf-chunk-v1"), 32 bytes
aad     = "tpf-v1" || keyVersion (4 bytes) || salt || nonce, com keyVersion = 1
.bin    = AES-256-GCM(DEK, nonce, chunk com padding, aad), com a tag de 128 bits no fim
chunkId = SHA-256 do .bin, em hexadecimal (minúsculas)
.hdr    = keyVersion;saltB64;nonceB64
```

```bash
mvn -q compile exec:java "-Dexec.args=abrir"             # abre e confere todos os chunks de selados/
mvn -q compile exec:java "-Dexec.args=abrir <chunkId>"   # lista os registos de um chunk
mvn -q compile exec:java "-Dexec.args=distribuicao"      # experiência 5 do E2-03
```
