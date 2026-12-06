package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Réplica voluntária do arquivo: liga-se ao PubSubHub do líder por WebSocket, regista-se com um token de
 * uso único (só na primeira vez), autentica-se por desafio-resposta Ed25519, envia heartbeats e o
 * inventário e guarda os chunks cifrados que o líder lhe envia com STORE.
 *
 * <p>E2-04: serve os chunks ao líder (FETCH → DATA, sem os verificar nem corrigir: quem verifica é o
 * líder), apaga-os (DELETE), guarda o manifesto de versão mais alta (MANIFESTO) e devolve-o (MANIFESTO?),
 * responde a INVENTARIO? e a desafios de posse (POSSE? → SHA-256(nonce || bytes)). Nunca decifra nada.
 *
 * <pre>
 * java -cp target/classes tpf.ReplicaService &lt;id&gt; &lt;url&gt; &lt;quotaBytes&gt; [token]
 * java -cp target/classes tpf.ReplicaService verificar &lt;id&gt;
 * </pre>
 *
 * <p>Concorrência: as callbacks do java.net.http.WebSocket só juntam os fragmentos de cada mensagem e
 * passam o trabalho para uma única thread ("trabalho"), onde corre todo o protocolo: OLA, PROVA, SUB,
 * STORE, ACK, HB e INVENTARIO. O estado da ligação só é lido e alterado nessa thread, e os envios nunca se
 * sobrepõem (o WebSocket do JDK não aceita um sendText antes de o anterior terminar). O agendador só
 * dispara os heartbeats e as religações, que também são executados na thread de trabalho.
 */
public final class ReplicaService {

    private static final String FORMATO_ID = "[\\w-]{1,64}";
    private static final long ENVIO_TIMEOUT_S = 10;

    /** Falhas deliberadas para as experiências, escolhidas com -Dtpf.falha=... */
    enum TipoFalha {
        NENHUMA, HASH, ID, QUOTA, PROVA_CHAVE, PROVA_ID, PROVA_REPETIDA, ANTES_PROVA, SUB_OUTRA, PUB_OUTRA,
        /** E2-04, falha 3: envia ACK antes de gravar e termina logo a seguir. */
        ACK_ANTES,
        /** E2-04: pausa:&lt;aposMs&gt;:&lt;duracaoMs&gt;, congela a réplica (como kill -STOP / kill -CONT). */
        PAUSA,
        /** E2-04: atraso:&lt;ms&gt;, cada STORE demora mais ms (réplica lenta: rede ou disco), para a falha 1. */
        ATRASO
    }

    record Falha(TipoFalha tipo, String argumento) {
        static Falha de(String valor) {
            if (valor == null || valor.isBlank()) {
                return new Falha(TipoFalha.NENHUMA, null);
            }
            String v = valor.strip();
            if (v.startsWith("id:") && v.length() > 3) {
                return new Falha(TipoFalha.ID, v.substring(3));
            }
            if (v.startsWith("quota:") && v.substring(6).matches("[1-9][0-9]{0,17}")) {
                return new Falha(TipoFalha.QUOTA, v.substring(6)); // quota anunciada no HB, maior do que a real
            }
            if (v.matches("pausa:[0-9]{1,9}:[1-9][0-9]{0,8}")) {
                return new Falha(TipoFalha.PAUSA, v.substring(6)); // <aposMs>:<duracaoMs>
            }
            if (v.matches("atraso:[1-9][0-9]{0,5}")) {
                return new Falha(TipoFalha.ATRASO, v.substring(7)); // <ms> por STORE
            }
            return switch (v) {
                case "hash" -> new Falha(TipoFalha.HASH, null);
                case "prova-chave" -> new Falha(TipoFalha.PROVA_CHAVE, null);
                case "prova-id" -> new Falha(TipoFalha.PROVA_ID, null);
                case "prova-repetida" -> new Falha(TipoFalha.PROVA_REPETIDA, null);
                case "antes-prova" -> new Falha(TipoFalha.ANTES_PROVA, null);
                case "sub-outra" -> new Falha(TipoFalha.SUB_OUTRA, null);
                case "pub-outra" -> new Falha(TipoFalha.PUB_OUTRA, null);
                case "ack-antes" -> new Falha(TipoFalha.ACK_ANTES, null);
                default -> throw new IllegalArgumentException("-Dtpf.falha desconhecida: " + valor + " (hash, id:<outro>, "
                        + "quota:<bytes>, prova-chave, prova-id, prova-repetida, antes-prova, sub-outra, pub-outra, "
                        + "ack-antes, pausa:<aposMs>:<duracaoMs>, atraso:<ms>)");
            };
        }
    }

    private final String id;
    private final URI url;
    private final String token;
    private final Falha falha;
    private final ArmazemChunks armazem;
    private final ChavesReplica chaves;
    private final FileChannel eventos;
    private final HttpClient cliente = HttpClient.newHttpClient();
    private final ScheduledExecutorService agendador = Executors.newSingleThreadScheduledExecutor(daemon("agendador"));
    private final ExecutorService trabalho = Executors.newSingleThreadExecutor(daemon("trabalho"));

    // Estado da ligação: só é lido e alterado na thread de trabalho
    private WebSocket ligacao;
    private boolean autenticada;
    private boolean registadaNestaExecucao;
    private boolean religacaoAgendada;
    private long backoff = Wire.BACKOFF_MIN_MS;
    private WebSocket ligacaoComErro; // ligação em que um envio já falhou: não se envia mais nada por ela
    private String provaAnterior; // só para a falha prova-repetida

    ReplicaService(String id, URI url, long quota, String token, Falha falha, Path pastaTrabalho)
            throws IOException, GeneralSecurityException {
        this.id = id;
        this.url = url;
        this.token = token;
        this.falha = falha;
        Path pasta = pastaTrabalho.resolve("dados-" + id);
        this.armazem = new ArmazemChunks(pasta, quota);
        this.chaves = ChavesReplica.lerOuCriar(pasta);
        this.eventos = FileChannel.open(pastaTrabalho.resolve("eventos-" + id + ".txt"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    public static void main(String[] args) throws Exception {
        try {
            System.out.println("Parâmetros: PERIODO_HB_MS=" + Wire.PERIODO_HB_MS + ", BACKOFF_MIN_MS="
                    + Wire.BACKOFF_MIN_MS + ", BACKOFF_MAX_MS=" + Wire.BACKOFF_MAX_MS);
        } catch (ExceptionInInitializerError e) {
            terminar("Parâmetro inválido: " + e.getCause().getMessage());
        }
        if (args.length == 2 && args[0].equals("verificar")) {
            System.exit(verificar(Path.of(""), args[1]));
        }
        if (args.length < 3 || args.length > 4) {
            terminar("Uso: ReplicaService <id> <url> <quotaBytes> [token]\n"
                    + "     ReplicaService verificar <id>\n"
                    + "Exemplo: ReplicaService r1 ws://localhost:8765 8388608 <token de /replica-token>");
        }
        String id = args[0];
        if (!id.matches(FORMATO_ID)) {
            terminar("O id só pode ter letras, números, _ e -, até 64 caracteres (recebido: " + id + ")");
        }
        URI url = null;
        try {
            url = URI.create(args[1]);
        } catch (IllegalArgumentException e) {
            terminar("URL inválido: " + args[1]);
        }
        if (!"ws".equals(url.getScheme()) && !"wss".equals(url.getScheme())) {
            terminar("O URL tem de começar por ws:// ou wss:// (recebido: " + args[1] + ")");
        }
        long quota = 0;
        try {
            quota = Long.parseLong(args[2]);
        } catch (NumberFormatException e) {
            terminar("quotaBytes tem de ser um inteiro (recebido: " + args[2] + ")");
        }
        if (quota < 1) {
            terminar("quotaBytes tem de ser positivo (recebido: " + quota + ")");
        }
        Falha falha = null;
        try {
            falha = Falha.de(System.getProperty("tpf.falha"));
        } catch (IllegalArgumentException e) {
            terminar(e.getMessage());
        }

        ReplicaService replica = new ReplicaService(id, url, quota, args.length == 4 ? args[3] : null, falha, Path.of(""));
        replica.arrancar();
        new CountDownLatch(1).await(); // as threads são daemon: o main fica à espera até System.exit
    }

    /** Primeira ligação e heartbeats periódicos (cada HB só é enviado se a ligação estiver autenticada). */
    void arrancar() {
        evento("ARRANQUE", "id=" + id + ";url=" + url + ";quota=" + armazem.quota() + ";usados=" + armazem.usados()
                + (falha.tipo() == TipoFalha.NENHUMA ? "" : ";falha=" + falha.tipo()
                + (falha.argumento() == null ? "" : ":" + falha.argumento())));
        trabalho.execute(this::ligar);
        agendador.scheduleAtFixedRate(() -> trabalho.execute(this::enviarHb),
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
        if (falha.tipo() == TipoFalha.PAUSA) {
            String[] tempos = falha.argumento().split(":");
            long apos = Long.parseLong(tempos[0]);
            long duracao = Long.parseLong(tempos[1]);
            // a thread de trabalho fica parada: sem HB, sem respostas, como um processo suspenso
            agendador.schedule(() -> trabalho.execute(() -> {
                falhaDeliberada("pausa de " + duracao + " ms (como kill -STOP)");
                try {
                    Thread.sleep(duracao);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                falhaDeliberada("fim da pausa (como kill -CONT)");
            }), apos, TimeUnit.MILLISECONDS);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Ligação, religação com backoff exponencial e callbacks do WebSocket
    // ---------------------------------------------------------------------------------------------

    /** Tenta abrir uma ligação; se falhar, agenda a religação seguinte. Corre na thread de trabalho. */
    private void ligar() {
        cliente.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .buildAsync(url, new Ouvinte())
                .whenComplete((ws, erro) -> {
                    if (erro != null) {
                        trabalho.execute(() -> {
                            evento("ERRO", "ligacao;" + causa(erro));
                            agendarReligar();
                        });
                    }
                });
    }

    /** Backoff exponencial: 1 s, 2 s, 4 s, ... até 30 s; volta a 1 s depois de uma ligação autenticada. */
    private void agendarReligar() {
        if (religacaoAgendada) {
            return;
        }
        religacaoAgendada = true;
        long espera = backoff;
        backoff = Math.min(backoff * 2, Wire.BACKOFF_MAX_MS);
        evento("RELIGAR", String.valueOf(espera));
        agendador.schedule(() -> trabalho.execute(() -> {
            religacaoAgendada = false;
            ligar();
        }), espera, TimeUnit.MILLISECONDS);
    }

    /**
     * Ouvinte de uma ligação. Junta os fragmentos de cada mensagem de texto (um STORE de 64 KB chega em
     * vários) e entrega a mensagem completa à thread de trabalho.
     */
    private final class Ouvinte implements WebSocket.Listener {
        private final StringBuilder parcial = new StringBuilder();

        @Override
        public void onOpen(WebSocket ws) {
            ws.request(1);
            trabalho.execute(() -> aoAbrir(ws));
        }

        @Override
        public CompletionStage<?> onText(WebSocket ws, CharSequence dados, boolean ultimo) {
            parcial.append(dados);
            if (ultimo) {
                String mensagem = parcial.toString();
                parcial.setLength(0);
                trabalho.execute(() -> tratar(ws, mensagem));
            }
            ws.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket ws, ByteBuffer dados, boolean ultimo) {
            ws.request(1); // o protocolo é de texto
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket ws, int codigo, String motivo) {
            trabalho.execute(() -> perdeuLigacao(ws, codigo, motivo));
            return null;
        }

        @Override
        public void onError(WebSocket ws, Throwable erro) {
            trabalho.execute(() -> perdeuLigacao(ws, -1, causa(erro)));
        }
    }

    /** Ligação aberta: envia OLA (com a chave e o token só no primeiro registo). */
    private void aoAbrir(WebSocket ws) {
        ligacao = ws;
        autenticada = false;
        boolean primeiroRegisto = token != null && !registadaNestaExecucao;
        enviar(ws, primeiroRegisto ? "OLA;" + id + ";" + chaves.publicaB64() + ";" + token : "OLA;" + id);
        if (falha.tipo() == TipoFalha.ANTES_PROVA) {
            falhaDeliberada("SUB antes da PROVA");
            enviar(ws, "SUB;" + Wire.topicoReplica(id));
        }
    }

    /**
     * Ligação perdida. Os códigos 4000–4999 são recusas do hub (protocolo, autenticação, réplica removida,
     * tópico proibido, ligação substituída): voltar a tentar não resolve, por isso a réplica termina. Nos
     * outros casos (líder parado, rede) religa com backoff.
     */
    private void perdeuLigacao(WebSocket ws, int codigo, String motivo) {
        if (ws != ligacao) {
            return; // ligação antiga, já tratada
        }
        ligacao = null;
        autenticada = false;
        evento("DESLIGADO", "codigo=" + codigo + (motivo == null || motivo.isEmpty() ? "" : ";motivo=" + limpar(motivo)));
        if (codigo >= 4000 && codigo <= 4999) {
            evento("ERRO", "o hub recusou a replica (" + limpar(motivo) + "); a replica termina");
            System.exit(2);
        }
        agendarReligar();
    }

    // ---------------------------------------------------------------------------------------------
    // Mensagens recebidas do hub
    // ---------------------------------------------------------------------------------------------

    private void tratar(WebSocket ws, String mensagem) {
        if (ws != ligacao) {
            return;
        }
        String tipo = mensagem.split(";", 2)[0];
        switch (tipo) {
            case "DESAFIO" -> responderDesafio(ws, mensagem);
            case "OK" -> aoAutenticar(ws);
            case "PUB" -> {
                String[] campos = mensagem.split(";", 3); // PUB;<topico>;<mensagem>
                if (campos.length != 3) {
                    evento("ERRO", "PUB mal formado recebido do hub");
                } else if (campos[1].equals(Wire.topicoReplica(id)) || campos[1].equals(Wire.TOPICO_CTL)) {
                    tratarDoLider(ws, campos[1], campos[2]);
                } else {
                    evento("ERRO", "mensagem inesperada em " + limpar(campos[1]));
                }
            }
            default -> evento("ERRO", "mensagem desconhecida do hub: " + limpar(tipo));
        }
    }

    /**
     * Mensagem publicada pelo líder no tópico desta réplica (STORE, FETCH, DELETE, MANIFESTO, POSSE?,
     * INVENTARIO?) ou no tópico de controlo (MANIFESTO?, INVENTARIO?).
     */
    private void tratarDoLider(WebSocket ws, String topico, String mensagem) {
        String tipo = Wire.tipo(mensagem);
        boolean ctl = topico.equals(Wire.TOPICO_CTL);
        try {
            switch (tipo) {
                case "STORE" -> {
                    if (!ctl) {
                        tratarStore(ws, mensagem);
                    }
                }
                case "FETCH" -> {
                    if (!ctl) {
                        tratarFetch(ws, Wire.Fetch.decode(mensagem));
                    }
                }
                case "DELETE" -> {
                    if (!ctl) {
                        tratarDelete(Wire.Delete.decode(mensagem));
                    }
                }
                case "MANIFESTO" -> {
                    if (!ctl) {
                        tratarManifesto(Wire.Manifesto.decode(mensagem));
                    }
                }
                case "POSSE?" -> {
                    if (!ctl) {
                        tratarPosse(ws, Wire.PedidoPosse.decode(mensagem));
                    }
                }
                case "MANIFESTO?" -> tratarPedidoManifesto(ws, Wire.PedidoManifesto.decode(mensagem));
                case "INVENTARIO?" -> enviarInventario(ws, Wire.PedidoInventario.decode(mensagem).pedido());
                default -> evento("ERRO", "mensagem desconhecida em " + limpar(topico) + ": " + limpar(tipo));
            }
        } catch (IllegalArgumentException e) {
            evento("ERRO", limpar(tipo) + " mal formada: " + limpar(e.getMessage()));
        } catch (IOException e) {
            evento("ERRO", limpar(tipo) + ";" + causa(e));
        }
    }

    /**
     * FETCH;pedido;chunkId → DATA;id;pedido;chunkId;versaoChave;salt;nonce;dados. A réplica devolve o que tem
     * no disco sem o verificar nem corrigir (quem verifica é o líder); se o chunk não existir, não responde.
     */
    private void tratarFetch(WebSocket ws, Wire.Fetch fetch) throws IOException {
        ArmazemChunks.Lido lido = armazem.ler(fetch.chunkId());
        if (lido == null) {
            evento("FETCH", fetch.chunkId() + ";nao existe (sem resposta)");
            return;
        }
        String[] hdr = lido.hdr().split(";", -1); // keyVersion;saltB64;nonceB64
        if (hdr.length != 3) {
            evento("ERRO", "fetch;" + fetch.chunkId() + ";.hdr ilegivel (sem resposta)");
            return;
        }
        Wire.Data data;
        try {
            data = new Wire.Data(id, fetch.pedido(), fetch.chunkId(), Integer.parseInt(hdr[0]),
                    Base64.getDecoder().decode(hdr[1]), Base64.getDecoder().decode(hdr[2]), lido.bin());
        } catch (IllegalArgumentException e) {
            evento("ERRO", "fetch;" + fetch.chunkId() + ";.hdr ilegivel (sem resposta)");
            return;
        }
        enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + data.encode());
        evento("FETCH", fetch.chunkId() + ";pedido=" + fetch.pedido() + ";bytes=" + lido.bin().length);
    }

    /** DELETE;chunkId: apaga o .bin e o .hdr, atualiza usados e regista REMOVIDO. */
    private void tratarDelete(Wire.Delete delete) throws IOException {
        long libertados = armazem.apagar(delete.chunkId());
        if (libertados >= 0) {
            evento("REMOVIDO", delete.chunkId() + ";bytes=" + libertados + ";usados=" + armazem.usados() + "/"
                    + armazem.quota());
        } else {
            evento("DELETE", delete.chunkId() + ";nao existia");
        }
    }

    /** MANIFESTO vindo do líder: guardado só se a versão for superior à guardada (de forma atómica). */
    private void tratarManifesto(Wire.Manifesto manifesto) throws IOException {
        long anterior = armazem.versaoManifesto();
        switch (armazem.guardarManifesto(manifesto)) {
            case GUARDADO -> evento("MANIFESTO", manifesto.versao() + ";guardado;anterior=" + anterior + ";bytes="
                    + manifesto.dados().length);
            case ANTIGO -> evento("MANIFESTO", manifesto.versao() + ";ignorado (guardada v" + anterior + ")");
            case HASH_DIFERE -> evento("ERRO", "manifesto v" + manifesto.versao() + ";o SHA-256 difere do chunkId");
        }
    }

    /** MANIFESTO?;pedido: responde com o manifesto guardado, tal como foi recebido; sem manifesto, não responde. */
    private void tratarPedidoManifesto(WebSocket ws, Wire.PedidoManifesto pedido) throws IOException {
        String manifesto = armazem.manifesto();
        if (manifesto == null) {
            evento("MANIFESTO?", pedido.pedido() + ";sem manifesto guardado");
            return;
        }
        enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + manifesto);
        evento("MANIFESTO?", pedido.pedido() + ";enviada a v" + armazem.versaoManifesto());
    }

    /** INVENTARIO;id;pedido;n;c1,c2,...: em resposta a INVENTARIO? e, com o pedido "0", depois de cada ligação. */
    private void enviarInventario(WebSocket ws, String pedido) {
        try {
            List<String> chunks = armazem.inventario();
            enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Inventario(id, pedido, chunks).encode());
            evento("INVENTARIO", chunks.size() + " chunks;pedido=" + pedido);
        } catch (IOException e) {
            evento("ERRO", "inventario;" + causa(e));
        }
    }

    /**
     * POSSE?;pedido;chunkId;inicio;comprimento;nonce → POSSE;id;pedido;SHA-256(nonce || bytes). Sem o chunk
     * (ou com o intervalo fora do ficheiro) não há resposta, e o líder regista POSSE_FALHOU.
     */
    private void tratarPosse(WebSocket ws, Wire.PedidoPosse pedido) throws IOException {
        byte[] trecho = armazem.trecho(pedido.chunkId(), pedido.inicio(), pedido.comprimento());
        if (trecho == null) {
            evento("POSSE", pedido.chunkId() + ";pedido=" + pedido.pedido() + ";sem os bytes (sem resposta)");
            return;
        }
        String resposta = ArmazemChunks.respostaPosse(pedido.nonce(), trecho);
        enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Posse(id, pedido.pedido(), resposta).encode());
        evento("POSSE", pedido.chunkId() + ";pedido=" + pedido.pedido());
    }

    /** DESAFIO;nonceB64 → PROVA;id;assinatura de "tpf-registo|" + id + "|" + nonceB64. */
    private void responderDesafio(WebSocket ws, String mensagem) {
        String[] campos = mensagem.split(";", -1);
        if (campos.length != 2) {
            evento("ERRO", "DESAFIO mal formado");
            return;
        }
        String nonceB64 = campos[1];
        try {
            String prova = switch (falha.tipo()) {
                case PROVA_CHAVE -> {
                    falhaDeliberada("PROVA assinada com outra chave");
                    yield "PROVA;" + id + ";" + assinarComOutraChave(id, nonceB64);
                }
                case PROVA_ID -> {
                    falhaDeliberada("PROVA assinada para outro id");
                    yield "PROVA;" + id + ";" + chaves.assinarProva(id + "-outro", nonceB64);
                }
                case PROVA_REPETIDA -> {
                    if (provaAnterior != null) {
                        falhaDeliberada("PROVA repetida da ligacao anterior");
                        yield provaAnterior;
                    }
                    provaAnterior = "PROVA;" + id + ";" + chaves.assinarProva(id, nonceB64);
                    yield provaAnterior;
                }
                default -> "PROVA;" + id + ";" + chaves.assinarProva(id, nonceB64);
            };
            enviar(ws, prova);
        } catch (GeneralSecurityException e) {
            evento("ERRO", "assinatura;" + causa(e));
        }
    }

    /** OK;id: autenticada. Subscreve os seus tópicos e envia o INVENTARIO e o primeiro HB. */
    private void aoAutenticar(WebSocket ws) {
        autenticada = true;
        registadaNestaExecucao = true;
        backoff = Wire.BACKOFF_MIN_MS;
        evento("LIGADO", url.toString());
        if (falha.tipo() == TipoFalha.PROVA_REPETIDA) {
            falhaDeliberada("fechar a ligacao para repetir esta PROVA na seguinte");
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "");
            return;
        }
        enviar(ws, "SUB;" + Wire.topicoReplica(id));
        enviar(ws, "SUB;" + Wire.TOPICO_CTL);
        if (falha.tipo() == TipoFalha.SUB_OUTRA) {
            falhaDeliberada("SUB no topico de outra replica");
            enviar(ws, "SUB;" + Wire.topicoReplica("outra"));
        }
        if (falha.tipo() == TipoFalha.PUB_OUTRA) {
            falhaDeliberada("PUB no topico de outra replica");
            enviar(ws, "PUB;" + Wire.topicoReplica("outra") + ";HB");
        }
        enviarInventario(ws, Wire.PEDIDO_ESPONTANEO); // depois de cada ligação autenticada
        enviarHb();
    }

    /**
     * STORE;chunkId;hdrB64;binB64: quota, hash, gravação atómica do .hdr e do .bin e só depois o ACK. Um
     * chunk que já existe recebe ACK sem ser reescrito.
     */
    private void tratarStore(WebSocket ws, String mensagem) {
        String[] campos = mensagem.split(";", -1);
        if (campos.length != 4) {
            evento("ERRO", "STORE mal formado");
            return;
        }
        String chunkId = campos[1];
        byte[] hdr;
        byte[] bin;
        try {
            hdr = Base64.getDecoder().decode(campos[2]);
            bin = Base64.getDecoder().decode(campos[3]);
        } catch (IllegalArgumentException e) {
            evento("ERRO", "STORE com Base64 invalido;" + limpar(chunkId));
            return;
        }
        if (falha.tipo() == TipoFalha.ATRASO) {
            try { // réplica lenta: os STORE seguintes ficam em fila, e o líder tem vários chunks em voo para ela
                Thread.sleep(Long.parseLong(falha.argumento()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (falha.tipo() == TipoFalha.ACK_ANTES) {
            // falha 3: o ACK sai antes de o chunk ser gravado e a réplica morre logo a seguir
            falhaDeliberada("ACK antes de gravar " + chunkId + ", e terminar");
            enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";" + new Wire.Ack(id, chunkId, chunkId).encode());
            Runtime.getRuntime().halt(137);
        }
        try {
            switch (armazem.guardar(chunkId, hdr, bin)) {
                case GUARDADO -> {
                    evento("STORE", chunkId + ";bytes=" + bin.length + ";usados=" + armazem.usados() + "/" + armazem.quota());
                    enviarAck(ws, chunkId, ArmazemChunks.sha256Hex(bin));
                }
                case JA_EXISTIA -> {
                    evento("STORE", chunkId + ";ja existia");
                    enviarAck(ws, chunkId, chunkId); // o hash foi conferido quando foi gravado
                }
                case QUOTA -> evento("QUOTA", chunkId + ";bytes=" + bin.length + ";usados=" + armazem.usados()
                        + ";quota=" + armazem.quota());
                case HASH_DIFERE -> evento("ERRO", "store;" + limpar(chunkId) + ";o SHA-256 do .bin difere do chunkId");
            }
        } catch (IOException e) {
            evento("ERRO", "store;" + chunkId + ";" + causa(e));
        }
    }

    /** ACK;id;chunkId;sha256, publicado em tpf-lider (com as falhas hash e id:outro para as experiências). */
    private void enviarAck(WebSocket ws, String chunkId, String sha256) {
        String idAck = id;
        String hash = sha256;
        if (falha.tipo() == TipoFalha.HASH) {
            hash = (hash.charAt(0) == '0' ? "1" : "0") + hash.substring(1);
            falhaDeliberada("ACK com hash errado para " + chunkId);
        } else if (falha.tipo() == TipoFalha.ID) {
            idAck = falha.argumento();
            falhaDeliberada("ACK com o id " + idAck + " para " + chunkId);
        }
        enviar(ws, "PUB;" + Wire.TOPICO_LIDER + ";ACK;" + idAck + ";" + chunkId + ";" + hash);
    }

    /**
     * HB;id;usados;quota;versaoManifesto: é por aqui que o líder conhece a quota, a ocupação e a versão do
     * manifesto guardado. Com a falha quota:&lt;bytes&gt; anuncia uma quota maior do que a real, para o líder
     * lhe enviar um STORE que não cabe.
     */
    private void enviarHb() {
        if (autenticada && ligacao != null) {
            long quota = falha.tipo() == TipoFalha.QUOTA ? Long.parseLong(falha.argumento()) : armazem.quota();
            enviar(ligacao, "PUB;" + Wire.TOPICO_LIDER + ";"
                    + new Wire.Hb(id, armazem.usados(), quota, armazem.versaoManifesto()).encode());
        }
    }

    /**
     * Envia e espera que o envio termine. Uma falha fecha a ligação e trata-a como perdida, mas só passados
     * 500 ms: se a falha veio de o hub ter fechado a ligação com uma recusa (4000–4999), o onClose com esse
     * código já está na fila da thread de trabalho e é tratado primeiro, e a réplica termina em vez de religar.
     */
    private void enviar(WebSocket ws, String texto) {
        if (ws != ligacao || ws == ligacaoComErro) {
            return;
        }
        try {
            ws.sendText(texto, true).get(ENVIO_TIMEOUT_S, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            ligacaoComErro = ws;
            evento("ERRO", "envio;" + causa(e));
            ws.abort();
            agendador.schedule(() -> trabalho.execute(() -> perdeuLigacao(ws, -1, "falha no envio")),
                    500, TimeUnit.MILLISECONDS);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Eventos, falhas deliberadas e utilitários
    // ---------------------------------------------------------------------------------------------

    /** Acrescenta instante;tipo;detalhe a eventos-&lt;id&gt;.txt e mostra "tipo detalhe" na consola. */
    private synchronized void evento(String tipo, String detalhe) {
        System.out.println(tipo + " " + detalhe);
        ByteBuffer buffer = ByteBuffer.wrap((System.currentTimeMillis() + ";" + tipo + ";" + detalhe + "\n")
                .getBytes(StandardCharsets.UTF_8));
        try {
            while (buffer.hasRemaining()) {
                eventos.write(buffer);
            }
        } catch (IOException e) {
            System.err.println("Falha ao escrever em eventos-" + id + ".txt: " + e.getMessage());
        }
    }

    private void falhaDeliberada(String descricao) {
        evento("FALHA", descricao);
    }

    /** Para a falha prova-chave: assina com um par de chaves acabado de gerar, que o hub não conhece. */
    private static String assinarComOutraChave(String id, String nonceB64) throws GeneralSecurityException {
        Signature assinatura = Signature.getInstance("Ed25519");
        assinatura.initSign(KeyPairGenerator.getInstance("Ed25519").generateKeyPair().getPrivate());
        assinatura.update((Wire.PREFIXO_PROVA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(assinatura.sign());
    }

    /**
     * Modo verificar: confere que o nome de cada .bin é o SHA-256 do seu conteúdo e que cada .bin tem o seu
     * .hdr. Devolve 0 se todos estiverem certos e 1 caso contrário.
     */
    static int verificar(Path pastaTrabalho, String id) throws IOException {
        Path pasta = pastaTrabalho.resolve("dados-" + id);
        if (!Files.isDirectory(pasta)) {
            System.err.println(pasta.toAbsolutePath() + " não existe");
            return 1;
        }
        int total = 0;
        int falhas = 0;
        long bytes = 0;
        try (DirectoryStream<Path> bins = Files.newDirectoryStream(pasta, "*.bin")) {
            for (Path bin : bins) {
                String nome = bin.getFileName().toString();
                if (!nome.matches("[0-9a-f]{64}\\.bin")) {
                    continue; // manifesto.bin: não é um chunk
                }
                total++;
                String chunkId = nome.substring(0, nome.length() - ".bin".length());
                byte[] dados = Files.readAllBytes(bin);
                bytes += dados.length;
                boolean hashCerto = ArmazemChunks.sha256Hex(dados).equals(chunkId);
                boolean temHdr = Files.exists(pasta.resolve(chunkId + ".hdr"));
                if (hashCerto && temHdr) {
                    System.out.println("OK     " + chunkId);
                } else {
                    falhas++;
                    System.out.println("FALHA  " + chunkId + (hashCerto ? "" : " (o SHA-256 difere do nome)")
                            + (temHdr ? "" : " (falta o .hdr)"));
                }
            }
        }
        System.out.println(total + " chunks, " + bytes + " bytes em " + pasta.toAbsolutePath() + ", " + falhas + " com falhas");
        return falhas == 0 ? 0 : 1;
    }

    private static String causa(Throwable erro) {
        Throwable t = erro;
        while ((t instanceof ExecutionException || t instanceof java.util.concurrent.CompletionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return limpar(String.valueOf(t));
    }

    private static String limpar(String texto) {
        return texto == null ? "" : texto.replaceAll("[;\\r\\n]", "_");
    }

    private static ThreadFactory daemon(String nome) {
        return tarefa -> {
            Thread thread = new Thread(tarefa, nome);
            thread.setDaemon(true);
            return thread;
        };
    }

    private static void terminar(String mensagem) {
        System.err.println(mensagem);
        System.exit(1);
    }
}
