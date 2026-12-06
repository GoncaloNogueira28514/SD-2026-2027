# tpf-replica

Réplica voluntária do arquivo. Liga-se ao `PubSubHub` do líder por WebSocket (`java.net.http.WebSocket`),
regista-se com um token de uso único, autentica-se por desafio-resposta Ed25519, envia heartbeats e o
inventário e guarda os chunks cifrados que recebe. Só usa o JDK (Java 17+), sem dependências.

- **E2-03** — registo, autenticação, `HB`, `INVENTARIO` e `STORE`/`ACK`.
- **E2-04 (este sprint)** — `FETCH` → `DATA`, `DELETE`, `MANIFESTO` (guardado só se a versão for superior),
  `MANIFESTO?`, `INVENTARIO?` e desafios de posse `POSSE?` → `POSSE`. O `HB` passa a levar a versão do
  manifesto guardado e o `INVENTARIO` o pedido a que responde.

A réplica **nunca** recebe a `master.key`, o catálogo em claro nem registos em claro, e **nunca decifra
nada** (nem chunks nem manifestos): guarda o `.bin` (texto cifrado com a tag GCM), o `.hdr`
(`keyVersion;salt;nonce`) e o `manifesto.bin`, e só confere a integridade pelo SHA-256 (o `chunkId`).

`Wire.java` é **o mesmo ficheiro** nos dois projetos (parâmetros, tópicos e mensagens com
`encode`/`decode`); o teste `WireTest` do líder falha se as duas cópias divergirem.

## Compilar e arrancar

Na pasta `tpf-replica`:

```bash
mvn -q compile
java -cp target/classes tpf.ReplicaService <id> <url> <quotaBytes> [token]
```

| Argumento | Exemplo | Significado |
| --- | --- | --- |
| `id` | `A` | Identificador da réplica: letras, números, `_` e `-`, até 64 caracteres |
| `url` | `ws://localhost:8765` | Endereço do `PubSubHub` (o porto é o `tpf.porto` do líder) |
| `quotaBytes` | `8388608` | Espaço que a réplica disponibiliza (8 MB no exemplo) |
| `token` | | Só no primeiro registo: o token dado por `/replica-token` (válido 10 min, uso único) |

> No Windows, se o `java` do PATH for o `javapath\java.exe` da Oracle, é um lançador que arranca o JVM
> como processo filho: terminar o lançador (por exemplo com o Gestor de Tarefas ou com `Stop-Process`)
> **não termina a réplica**. Para os ensaios de falha, use o `java.exe` do JDK (`$env:JAVA_HOME\bin\java.exe`)
> ou termine o processo `java.exe` cuja linha de comando tem `tpf.ReplicaService <id>`.

### Lançar N réplicas

Cada réplica guarda tudo em `dados-<id>/` e `eventos-<id>.txt`, por isso várias réplicas podem correr na
mesma pasta, com ids diferentes. Em PowerShell:

```powershell
.\lancar-replicas.ps1 -Tokens <t1>,<t2>,<t3>          # primeiro registo de r1, r2 e r3
.\lancar-replicas.ps1 -N 3                             # religar r1, r2 e r3, já registadas
.\lancar-replicas.ps1 -N 4 -QuotaMB 8,2,4,6            # quatro réplicas com quotas diferentes
```

## Ficheiros

| Ficheiro | Conteúdo |
| --- | --- |
| `dados-<id>/chave-privada.pk8` / `chave-publica.x509` | Par Ed25519, só legível pelo dono |
| `dados-<id>/<chunkId>.bin` / `.hdr` | Chunk cifrado (igual ao `selados/<chunkId>.bin` do líder) e o seu cabeçalho |
| `dados-<id>/manifesto.bin` | **E2-04.** A mensagem `MANIFESTO` de versão mais alta recebida, tal como chegou (cifrada) |
| `eventos-<id>.txt` | Uma linha por evento: `instante;EVENTO;detalhe` |

`usados` é a soma dos `<chunkId>.bin` (o `manifesto.bin` não conta), recalculada em cada arranque e mantida
a cada `STORE` e `DELETE`. O `manifesto.bin` é lido do disco sempre que é pedido: se o ficheiro for trocado
(ensaio 11(e)), a réplica passa a servir o que lá está.

## Protocolo, do lado da réplica

```text
réplica → hub   OLA;<id>;<chavePublicaB64>;<token>  |  OLA;<id>
hub → réplica   DESAFIO;<nonceB64>
réplica → hub   PROVA;<id>;<assinaturaB64>              Ed25519 de "tpf-registo|" + id + "|" + nonceB64
hub → réplica   OK;<id>
réplica → hub   SUB;tpf-r-<id>   e   SUB;tpf-ctl
réplica → líder INVENTARIO;<id>;0;<n>;<c1>,<c2>,...      depois de cada ligação (pedido 0 = espontâneo)
réplica → líder HB;<id>;<usados>;<quota>;<versaoManifesto>   a cada PERIODO_HB_MS

em tpf-r-<id>:
  STORE;<chunkId>;<hdrB64>;<binB64>            → ACK;<id>;<chunkId>;<sha256>          (só depois de gravar)
  FETCH;<pedido>;<chunkId>                     → DATA;<id>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
  DELETE;<chunkId>                             → (apaga; evento REMOVIDO)
  MANIFESTO;<versao>;<chunkId>;...;<dados>     → (guarda só se versao > guardada)
  POSSE?;<pedido>;<chunkId>;<inicio>;<comp>;<nonce>  → POSSE;<id>;<pedido>;<sha256(nonce || bytes)>
  INVENTARIO?;<pedido>                         → INVENTARIO;<id>;<pedido>;<n>;...
em tpf-ctl (difusão, recuperação total):
  MANIFESTO?;<pedido>                          → MANIFESTO;<versao>;... (o guardado; sem manifesto, não responde)
  INVENTARIO?;<pedido>                         → INVENTARIO;<id>;<pedido>;<n>;...
```

Todas as respostas vão como `PUB;tpf-lider;<mensagem>`.

| Mensagem | Tratamento |
| --- | --- |
| `STORE` | Se o chunk já existe **com o hash certo**, `ACK` sem reescrever (uma cópia corrompida é substituída). Se `usados + tamanho > quota`, `QUOTA`. Hash diferente do `chunkId` → recusa. Grava `.hdr` e `.bin` (temporário + `force` + `ATOMIC_MOVE`) e só então `ACK`. |
| `FETCH` | Lê o `.bin` e o `.hdr` e responde `DATA` **sem verificar nem corrigir** (quem verifica é o líder). Sem o chunk, não responde. |
| `DELETE` | Apaga o `.bin` e depois o `.hdr`, atualiza `usados`, regista `REMOVIDO`. |
| `MANIFESTO` | Guarda em `manifesto.bin` só se a versão for superior à guardada e o SHA-256 dos dados for o `chunkId`; escrita atómica. A versão passa a ir no `HB`. |
| `MANIFESTO?` | Responde com o manifesto guardado (se existir). |
| `INVENTARIO?` | Responde com a lista dos `chunkId` presentes. |
| `POSSE?` | Lê `comprimento` bytes a partir de `inicio` do `.bin` e responde `SHA-256(nonce ‖ bytes)`. Sem o chunk ou fora do ficheiro, não responde. |

## Religação

`DESLIGADO` e nova tentativa com backoff exponencial: `RELIGAR 1000`, `2000`, `4000`, …, até `30000`, e
volta a 1 s depois de uma ligação autenticada. Os fechos 4000–4999 são recusas do hub: a réplica regista
`ERRO` e termina.

## Eventos

| Evento | Quando |
| --- | --- |
| `ARRANQUE` | Arranque, com id, url, quota e usados |
| `LIGADO` / `DESLIGADO` / `RELIGAR <ms>` | Ligação autenticada / perdida / próxima tentativa |
| `INVENTARIO` | Inventário enviado, com o número de chunks e o pedido |
| `STORE` / `QUOTA` | Chunk guardado (ou já existente) / recusado por falta de quota |
| `FETCH` | **E2-04.** Chunk servido (ou inexistente, sem resposta) |
| `REMOVIDO` / `DELETE` | **E2-04.** Chunk apagado / `DELETE` de um chunk que não existia |
| `MANIFESTO` | **E2-04.** Manifesto guardado ou ignorado (versão não superior) |
| `MANIFESTO?` | **E2-04.** Manifesto enviado (ou nenhum guardado) |
| `POSSE` | **E2-04.** Desafio respondido (ou sem os bytes) |
| `ERRO` / `FALHA` | Qualquer falha / uma falha deliberada |

## Falhas deliberadas (para as experiências)

Com `-Dtpf.falha=<falha>` antes de `-cp`:

| Falha | Efeito | Ensaio |
| --- | --- | --- |
| `hash`, `id:<outro>`, `quota:<bytes>` | `ACK` com hash errado / com outro id / quota anunciada maior do que a real | E2-03 |
| `prova-chave`, `prova-id`, `prova-repetida`, `antes-prova`, `sub-outra`, `pub-outra` | autenticação e tópicos | E2-03 |
| `ack-antes` | **E2-04, falha 3:** envia `ACK` antes de gravar e termina logo a seguir | falha 3 |
| `pausa:<aposMs>:<duracaoMs>` | **E2-04:** congela a réplica durante `duracaoMs` (sem `HB` nem respostas), `aposMs` depois do arranque: o equivalente a `kill -STOP` / `kill -CONT`, que não existem no Windows | falha 4 |
| `atraso:<ms>` | **E2-04:** cada `STORE` demora mais `<ms>` (réplica lenta: rede ou disco). Em localhost os `ACK` chegam antes de o líder selar o chunk seguinte e nunca há dois `STORE` em voo para a mesma réplica — que é o caso que a reserva de espaço protege —, por isso a falha 1 só se manifesta com réplicas lentas | falha 1 |

## Verificar os chunks guardados

```bash
java -cp target/classes tpf.ReplicaService verificar A
```

Confere que o nome de cada `<chunkId>.bin` é o SHA-256 do conteúdo e que cada `.bin` tem o seu `.hdr`.

## Testes

```bash
mvn test
```

`ArmazemChunksTest` (E2-03: quota, hash, chunk repetido, gravação atómica, `usados` no arranque),
`ArmazemManutencaoTest` (E2-04: `ler`, `apagar`, `trecho`, resposta de posse igual à do líder, manifesto
só com versão superior, persistido e fora do inventário, cópia corrompida substituída por um `STORE`) e
`ChavesReplicaTest`.

## Parâmetros

| Propriedade | Por omissão | Significado |
| --- | --- | --- |
| `tpf.hb` | 2000 | `PERIODO_HB_MS` |
| `tpf.backoffMin` / `tpf.backoffMax` | 1000 / 30000 | backoff das religações |
