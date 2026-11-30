# tpf-replica

Réplica voluntária do arquivo (sprint E2-03). Liga-se ao `PubSubHub` do líder por WebSocket
(`java.net.http.WebSocket`), regista-se com um token de uso único, autentica-se por desafio-resposta
Ed25519, envia heartbeats e o inventário e guarda os chunks cifrados que recebe com `STORE`. Só usa o
JDK (Java 17+), sem dependências.

A réplica **nunca** recebe a `master.key`, o catálogo nem registos em claro: guarda apenas o `.bin`
(texto cifrado com a tag GCM) e o `.hdr` (`keyVersion;salt;nonce`) de cada chunk, e só confere a sua
integridade pelo SHA-256, que é o `chunkId`.

## Compilar e arrancar

Na pasta `tpf-replica`:

```bash
mvn -q compile
java -cp target/classes tpf.ReplicaService <id> <url> <quotaBytes> [token]
```

| Argumento | Exemplo | Significado |
| --- | --- | --- |
| `id` | `r1` | Identificador da réplica: letras, números, `_` e `-`, até 64 caracteres |
| `url` | `ws://localhost:8765` | Endereço do `PubSubHub` (o porto é o `tpf.porto` do líder) |
| `quotaBytes` | `8388608` | Espaço que a réplica disponibiliza (8 MB no exemplo) |
| `token` | | Só no primeiro registo: o token dado por `/replica-token` (válido 10 min, uso único) |

Também se pode usar `mvn -q exec:java "-Dexec.args=r1 ws://localhost:8765 8388608 <token>"`, mas para
várias réplicas na mesma pasta é melhor compilar uma vez e arrancar cada uma com `java -cp`.

### Lançar N réplicas

Cada réplica guarda tudo em `dados-<id>/` e `eventos-<id>.txt`, por isso várias réplicas podem correr na
mesma pasta, desde que tenham ids diferentes. Em PowerShell, o script `lancar-replicas.ps1` abre uma
janela por réplica:

```powershell
.\lancar-replicas.ps1 -Tokens <t1>,<t2>,<t3>          # primeiro registo de r1, r2 e r3
.\lancar-replicas.ps1 -N 3                             # religar r1, r2 e r3, já registadas
.\lancar-replicas.ps1 -N 4 -QuotaMB 8,2,4,6            # quatro réplicas com quotas diferentes
.\lancar-replicas.ps1 -N 3 -Url ws://192.168.1.10:8765 # líder noutra máquina
```

Sem o script, abrir um terminal por réplica e correr o comando `java -cp ...` com ids diferentes.

## Ficheiros

| Ficheiro | Conteúdo |
| --- | --- |
| `dados-<id>/chave-privada.pk8` | Chave privada Ed25519 em PKCS#8, gerada no primeiro arranque, só legível pelo dono |
| `dados-<id>/chave-publica.x509` | Chave pública Ed25519 em X.509 (a que vai no `OLA` e fica em `replicas.txt` do líder) |
| `dados-<id>/<chunkId>.bin` | Chunk cifrado, igual ao `selados/<chunkId>.bin` do líder |
| `dados-<id>/<chunkId>.hdr` | Cabeçalho do chunk: `keyVersion;salt;nonce` |
| `eventos-<id>.txt` | Uma linha por evento: `instante;EVENTO;detalhe` |

`usados` é a soma dos `.bin` de `dados-<id>/`, recalculada em cada arranque. Tudo isto está no
`.gitignore` (a pasta `dados-*` tem a chave privada).

## Protocolo, do lado da réplica

```text
réplica → hub   OLA;<id>;<chavePublicaB64>;<token>      primeiro registo (quando há token)
réplica → hub   OLA;<id>                                ligações seguintes
hub → réplica   DESAFIO;<nonceB64>
réplica → hub   PROVA;<id>;<assinaturaB64>              Ed25519 de "tpf-registo|" + id + "|" + nonceB64
hub → réplica   OK;<id>
réplica → hub   SUB;tpf-r-<id>   e   SUB;tpf-ctl
réplica → hub   PUB;tpf-lider;INVENTARIO;<id>;<chunkId1>,<chunkId2>,...   depois de cada ligação
réplica → hub   PUB;tpf-lider;HB;<id>;<usados>;<quota>                    a cada PERIODO_HB_MS
hub → réplica   PUB;tpf-r-<id>;STORE;<chunkId>;<hdrB64>;<binB64>
réplica → hub   PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>                 só depois de gravar
```

Tratamento de `STORE`:

1. Se o chunk já existe, responde `ACK` sem o reescrever.
2. Se `usados + tamanho > quota`, recusa e regista `QUOTA` (sem `ACK`).
3. Calcula o SHA-256 do `.bin`; se for diferente do `chunkId`, recusa e regista `ERRO`.
4. Grava o `.hdr` e depois o `.bin`, cada um num temporário forçado para o disco (`force`) e movido com
   `ATOMIC_MOVE`, e atualiza `usados`.
5. Só então publica o `ACK`.

## Religação

Quando a ligação cai (líder parado, rede), a réplica regista `DESLIGADO` e tenta de novo com backoff
exponencial: `RELIGAR 1000`, `2000`, `4000`, …, até `30000`, e volta a 1 s depois de uma ligação
autenticada. Os fechos com código 4000–4999 são recusas do hub (protocolo, autenticação, réplica
removida, tópico proibido, ligação substituída): voltar a tentar não resolve, por isso a réplica regista
`ERRO` e termina.

## Eventos

| Evento | Quando |
| --- | --- |
| `ARRANQUE` | Arranque, com id, url, quota e usados |
| `LIGADO` | Ligação autenticada (`OK` recebido) |
| `DESLIGADO` | Ligação perdida, com o código e o motivo |
| `RELIGAR <ms>` | Próxima tentativa daqui a `<ms>` |
| `INVENTARIO` | Inventário enviado, com o número de chunks |
| `STORE` | Chunk guardado (ou já existente) |
| `QUOTA` | `STORE` recusado por falta de quota |
| `ERRO` | Qualquer falha (hash diferente, envio, recusa do hub, …) |
| `FALHA` | Uma falha deliberada (ver abaixo) |

## Falhas deliberadas (para as experiências)

Com `-Dtpf.falha=<falha>` antes de `-cp`, por exemplo
`java -Dtpf.falha=hash -cp target/classes tpf.ReplicaService r4 ws://localhost:8765 8388608`:

| Falha | Efeito | Experiência |
| --- | --- | --- |
| `hash` | Guarda o chunk mas responde `ACK` com um hash errado | 8 |
| `id:<outro>` | Responde `ACK` com o id de outra réplica | 9 |
| `quota:<bytes>` | Anuncia no `HB` uma quota maior do que a real, para receber `STORE` que não cabem | 7 |
| `prova-chave` | Assina a `PROVA` com outra chave | 1 |
| `prova-id` | Assina a `PROVA` para outro id | critérios |
| `prova-repetida` | Fecha a ligação depois do `OK` e repete a mesma `PROVA` na ligação seguinte | critérios |
| `antes-prova` | Envia `SUB` antes da `PROVA` | critérios |
| `sub-outra` / `pub-outra` | Subscreve / publica no tópico `tpf-r-outra` | critérios |

## Verificar os chunks guardados

```bash
java -cp target/classes tpf.ReplicaService verificar r1
```

Confere que o nome de cada `.bin` é o SHA-256 do seu conteúdo e que cada `.bin` tem o seu `.hdr`
(`OK`/`FALHA` por chunk). Para confirmar que não há texto em claro:
`Select-String -Path dados-r1\* -SimpleMatch "Lorem"` (ou `grep -r Lorem dados-r1/`) não devolve nada.

## Testes

```bash
mvn test
```

`ArmazemChunksTest` (quota, hash, chunk repetido, gravação atómica, `usados` no arranque) e
`ChavesReplicaTest` (persistência das chaves e assinatura da `PROVA` tal como o hub a verifica).

## Parâmetros

| Propriedade | Por omissão | Significado |
| --- | --- | --- |
| `tpf.hb` | 2000 | `PERIODO_HB_MS` |
| `tpf.backoffMin` | 1000 | `BACKOFF_MIN_MS` |
| `tpf.backoffMax` | 30000 | `BACKOFF_MAX_MS` |
