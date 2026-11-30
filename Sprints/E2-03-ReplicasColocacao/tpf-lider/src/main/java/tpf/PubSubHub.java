package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

/**
 * Hub pub/sub sobre WebSocket, no mesmo processo do LeaderBot. As réplicas ligam-se a ele, registam-se
 * com um token de uso único, autenticam-se por desafio-resposta Ed25519, subscrevem os seus tópicos e
 * publicam para o líder.
 *
 * <pre>
 * réplica → hub   OLA;&lt;id&gt;;&lt;chavePublicaB64&gt;;&lt;token&gt;   primeiro registo
 *                 OLA;&lt;id&gt;                                 ligações seguintes
 * hub → réplica   DESAFIO;&lt;nonceB64&gt;                        32 bytes de SecureRandom, novos em cada ligação
 * réplica → hub   PROVA;&lt;id&gt;;&lt;assinaturaB64&gt;               Ed25519 de "tpf-registo|" + id + "|" + nonceB64
 * hub → réplica   OK;&lt;id&gt;                                  autenticada (acrescento a este protocolo)
 * réplica → hub   SUB;&lt;topico&gt;                              só tpf-r-&lt;o seu id&gt; e tpf-ctl
 * réplica → hub   PUB;tpf-lider;&lt;mensagem&gt;                 HB, INVENTARIO e ACK, entregues ao líder
 * hub → réplica   PUB;&lt;topico&gt;;&lt;mensagem&gt;                    o que o líder publicou num tópico subscrito
 * </pre>
 *
 * <p>Cada ligação passa por NOVA → DESAFIADA → AUTENTICADA. Uma mensagem fora de ordem (SUB ou PUB antes
 * da PROVA, um segundo OLA, uma PROVA sem desafio) ou um tópico proibido fecham a ligação com um código
 * 4000–4004 e o motivo, e registam ERRO.
 *
 * <p>Concorrência: o Java-WebSocket tem uma thread de seleção e várias de trabalho, e cada ligação é
 * sempre tratada pela mesma thread de trabalho, por isso as mensagens de uma ligação chegam por ordem.
 * O estado de cada ligação (Sessao) é sincronizado nela própria; as subscrições, os tokens, as réplicas
 * registadas e as ligações autenticadas estão em ConcurrentHashMap, porque também são usados pelo
 * Replicador (publish), pelo JDA (/replica-token e /replica-remover) e pelo /estado. As alterações a
 * replicas.txt são feitas com o monitor registo adquirido, para o ficheiro e o mapa nunca divergirem.
 */
public class PubSubHub extends WebSocketServer {

    enum EstadoLigacao { NOVA, DESAFIADA, AUTENTICADA }

    // Códigos de fecho da ligação (4000–4999 estão reservados para as aplicações)
    static final int FECHO_PROTOCOLO = 4000;
    static final int FECHO_AUTENTICACAO = 4001;
    static final int FECHO_REMOVIDA = 4002;
    static final int FECHO_PROIBIDO = 4003;
    static final int FECHO_SUBSTITUIDA = 4004;

    /** Prefixo da mensagem assinada na PROVA. */
    static final String PREFIXO_PROVA = "tpf-registo|";
    private static final int NONCE_BYTES = 32;
    private static final int TOKEN_BYTES = 32;
    private static final String FORMATO_ID = "[\\w-]{1,64}";

    /** Quem recebe as mensagens publicadas em tpf-lider: o líder, com o id autenticado da ligação. */
    @FunctionalInterface
    interface Entrega {
        void entregar(String idAutenticado, String mensagem);
    }

    /** Estado de uma ligação, guardado como attachment do WebSocket. */
    private static final class Sessao {
        EstadoLigacao estado = EstadoLigacao.NOVA;
        String id;
        String nonceB64;          // desafio em curso; descartado depois de uma tentativa
        PublicKey chave;          // chave com que a PROVA vai ser verificada
        String chaveB64;          // só no primeiro registo: a chave enviada no OLA
        String token;             // só no primeiro registo: consumido depois de uma PROVA válida
        final Set<String> topicos = new HashSet<>();
        volatile boolean fechada;
    }

    /** topico → ligações que o subscreveram. */
    final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    /** token → instante em que foi gerado (ms do relógio monotónico). Só em memória. */
    final Map<String, Long> tokens = new ConcurrentHashMap<>();
    /** id → chave pública em Base64 (X.509): espelho de replicas.txt. */
    private final Map<String, String> registadas = new ConcurrentHashMap<>();
    /** id → ligação autenticada atual dessa réplica. */
    private final Map<String, WebSocket> ligacoes = new ConcurrentHashMap<>();
    private final Object registo = new Object();

    private final Path ficheiroReplicas;
    private final Path temporario;
    private final Entrega entrega;
    private final Consumer<String> aoRegistar;
    private final BiConsumer<String, String> evento;
    private final LongSupplier relogio;
    private final long validadeTokenMs;
    private final SecureRandom rng = new SecureRandom();

    private final CountDownLatch arranque = new CountDownLatch(1);
    private final AtomicReference<Exception> falhaArranque = new AtomicReference<>();

    /**
     * @param porto            porto TCP (0 escolhe um livre, para os testes)
     * @param ficheiroReplicas replicas.txt, com uma linha id;chavePublicaB64 por réplica registada
     * @param temporario       ficheiro temporário das gravações atómicas de replicas.txt
     * @param entrega          destino das mensagens PUB;tpf-lider;...
     * @param aoRegistar       chamado com o id de cada réplica nova, depois de gravada em replicas.txt
     * @param evento           destino dos eventos (tipo, detalhe)
     */
    PubSubHub(int porto, Path ficheiroReplicas, Path temporario, Entrega entrega, Consumer<String> aoRegistar,
              BiConsumer<String, String> evento, LongSupplier relogio, long validadeTokenMs) throws IOException {
        super(new InetSocketAddress(porto));
        this.ficheiroReplicas = ficheiroReplicas;
        this.temporario = temporario;
        this.entrega = entrega;
        this.aoRegistar = aoRegistar;
        this.evento = evento;
        this.relogio = relogio;
        this.validadeTokenMs = validadeTokenMs;
        setReuseAddr(true);
        Files.deleteIfExists(temporario);
        carregarReplicas();
    }

    PubSubHub(Path ficheiroReplicas, Path temporario, Entrega entrega, Consumer<String> aoRegistar,
              BiConsumer<String, String> evento) throws IOException {
        this(Wire.PORTO, ficheiroReplicas, temporario, entrega, aoRegistar, evento,
                () -> System.nanoTime() / 1_000_000, Wire.TOKEN_VALIDADE_MS);
    }

    /** Arranca o servidor e espera que fique à escuta; lança IOException se não conseguir (porto ocupado). */
    void iniciar() throws IOException, InterruptedException {
        start();
        if (!arranque.await(10, TimeUnit.SECONDS)) {
            throw new IOException("o PubSubHub não ficou à escuta em 10 s");
        }
        Exception falha = falhaArranque.get();
        if (falha != null) {
            throw new IOException("o PubSubHub não arrancou no porto " + getAddress().getPort() + ": " + falha, falha);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Tokens, réplicas registadas e publicação (usados pelo líder)
    // ---------------------------------------------------------------------------------------------

    /** /replica-token: gera um token de uso único, válido durante TOKEN_VALIDADE_MS. */
    String gerarToken() {
        long agora = relogio.getAsLong();
        tokens.values().removeIf(criado -> agora - criado >= validadeTokenMs); // limpa os expirados
        byte[] bytes = new byte[TOKEN_BYTES];
        rng.nextBytes(bytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        tokens.put(token, agora);
        return token;
    }

    /** O token existe e ainda está dentro da validade (não o consome). */
    private boolean tokenValido(String token) {
        Long criado = tokens.get(token);
        return criado != null && relogio.getAsLong() - criado < validadeTokenMs;
    }

    /** Consome o token de forma atómica: só uma PROVA o consegue usar, mesmo com duas ligações ao mesmo tempo. */
    private boolean consumirToken(String token) {
        Long criado = tokens.remove(token);
        return criado != null && relogio.getAsLong() - criado < validadeTokenMs;
    }

    /**
     * Publica a mensagem no tópico: só as ligações que o subscreveram a recebem, como PUB;topico;mensagem.
     * Devolve o número de ligações a quem foi entregue (0 se ninguém o subscreveu).
     */
    int publish(String topico, String mensagem) {
        Set<WebSocket> subscritores = subscricoes.get(topico);
        if (subscritores == null) {
            return 0;
        }
        String texto = "PUB;" + topico + ";" + mensagem;
        int entregues = 0;
        for (WebSocket ligacao : subscritores) {
            if (ligacao.isOpen()) {
                try {
                    ligacao.send(texto);
                    entregues++;
                } catch (RuntimeException e) { // a ligação fechou entre isOpen e send
                    evento.accept("ERRO", "hub;publish;topico=" + topico + ";causa=" + Registo.limpar(e.toString()));
                }
            }
        }
        return entregues;
    }

    boolean registada(String id) {
        return registadas.containsKey(id);
    }

    Set<String> idsRegistados() {
        return new HashSet<>(registadas.keySet());
    }

    boolean ligada(String id) {
        WebSocket ligacao = ligacoes.get(id);
        return ligacao != null && ligacao.isOpen();
    }

    /**
     * /replica-remover: revoga a chave (tira a réplica de replicas.txt) e fecha a ligação, se existir.
     * Devolve false se a réplica não estava registada.
     */
    boolean removerReplica(String id) throws IOException {
        synchronized (registo) {
            String chave = registadas.remove(id);
            if (chave == null) {
                return false;
            }
            try {
                gravarReplicas();
            } catch (IOException e) {
                registadas.put(id, chave); // o ficheiro e o mapa não podem divergir
                throw e;
            }
        }
        WebSocket ligacao = ligacoes.remove(id);
        if (ligacao != null) {
            ligacao.close(FECHO_REMOVIDA, "replica removida pelo administrador");
        }
        evento.accept("REPLICA-REMOVIDA", id);
        return true;
    }

    // ---------------------------------------------------------------------------------------------
    // Callbacks do WebSocketServer
    // ---------------------------------------------------------------------------------------------

    @Override
    public void onStart() {
        evento.accept("HUB", "a escuta em ws://0.0.0.0:" + getPort() + " (" + registadas.size() + " replicas registadas)");
        arranque.countDown();
    }

    @Override
    public void onOpen(WebSocket ligacao, ClientHandshake handshake) {
        ligacao.setAttachment(new Sessao());
    }

    @Override
    public void onMessage(WebSocket ligacao, String mensagem) {
        Sessao sessao = ligacao.getAttachment();
        if (sessao == null || sessao.fechada) {
            return;
        }
        String paraLider = null;
        String idLider = null;
        synchronized (sessao) {
            String tipo = mensagem.split(";", 2)[0];
            switch (sessao.estado) {
                case NOVA -> {
                    if (tipo.equals("OLA")) {
                        tratarOla(ligacao, sessao, mensagem);
                    } else {
                        recusar(ligacao, sessao, FECHO_PROTOCOLO, tipo + " antes de OLA");
                    }
                }
                case DESAFIADA -> {
                    if (tipo.equals("PROVA")) {
                        tratarProva(ligacao, sessao, mensagem);
                    } else {
                        recusar(ligacao, sessao, FECHO_PROTOCOLO, tipo + " antes de uma PROVA valida");
                    }
                }
                case AUTENTICADA -> {
                    switch (tipo) {
                        case "SUB" -> tratarSub(ligacao, sessao, mensagem);
                        case "PUB" -> {
                            String[] campos = mensagem.split(";", 3);
                            if (campos.length != 3) {
                                recusar(ligacao, sessao, FECHO_PROTOCOLO, "PUB mal formado");
                            } else if (!campos[1].equals(Wire.TOPICO_LIDER)) {
                                recusar(ligacao, sessao, FECHO_PROIBIDO, "PUB em " + campos[1] + " nao permitido");
                            } else {
                                paraLider = campos[2];
                                idLider = sessao.id;
                            }
                        }
                        case "OLA" -> recusar(ligacao, sessao, FECHO_PROTOCOLO, "segundo OLA");
                        case "PROVA" -> recusar(ligacao, sessao, FECHO_PROTOCOLO, "PROVA sem desafio");
                        default -> recusar(ligacao, sessao, FECHO_PROTOCOLO, "mensagem desconhecida " + tipo);
                    }
                }
            }
        }
        // entregue fora do monitor da sessão: o líder adquire os seus próprios monitores
        if (paraLider != null) {
            try {
                entrega.entregar(idLider, paraLider);
            } catch (RuntimeException e) { // um erro do líder não deve fechar a ligação da réplica
                evento.accept("ERRO", "hub;entrega;id=" + idLider + ";causa=" + Registo.limpar(e.toString()));
            }
        }
    }

    @Override
    public void onMessage(WebSocket ligacao, ByteBuffer mensagem) {
        Sessao sessao = ligacao.getAttachment();
        if (sessao != null && !sessao.fechada) {
            synchronized (sessao) {
                recusar(ligacao, sessao, FECHO_PROTOCOLO, "mensagem binaria (o protocolo e de texto)");
            }
        }
    }

    @Override
    public void onClose(WebSocket ligacao, int codigo, String motivo, boolean remoto) {
        Sessao sessao = ligacao.getAttachment();
        if (sessao == null) {
            return;
        }
        sessao.fechada = true;
        synchronized (sessao) {
            for (String topico : sessao.topicos) {
                Set<WebSocket> subscritores = subscricoes.get(topico);
                if (subscritores != null) {
                    subscritores.remove(ligacao);
                }
            }
            if (sessao.estado == EstadoLigacao.AUTENTICADA) {
                ligacoes.remove(sessao.id, ligacao); // só se ainda for a ligação atual desta réplica
                evento.accept("DESLIGADA", sessao.id + ";codigo=" + codigo + (motivo == null || motivo.isEmpty()
                        ? "" : ";motivo=" + Registo.limpar(motivo)));
            }
        }
    }

    @Override
    public void onError(WebSocket ligacao, Exception erro) {
        if (ligacao == null) { // erro do próprio servidor, por exemplo o porto já estar ocupado
            falhaArranque.compareAndSet(null, erro);
            arranque.countDown();
        }
        evento.accept("ERRO", "hub;" + (ligacao == null ? "servidor" : endereco(ligacao)) + ";causa="
                + Registo.limpar(String.valueOf(erro)));
    }

    // ---------------------------------------------------------------------------------------------
    // Protocolo de registo e autenticação (chamado com o monitor da sessão adquirido)
    // ---------------------------------------------------------------------------------------------

    private void tratarOla(WebSocket ligacao, Sessao sessao, String mensagem) {
        String[] campos = mensagem.split(";", -1);
        if ((campos.length != 2 && campos.length != 4) || !campos[1].matches(FORMATO_ID)) {
            recusar(ligacao, sessao, FECHO_PROTOCOLO, "OLA mal formado");
            return;
        }
        String id = campos[1];
        sessao.id = id;
        String chaveRegistada = registadas.get(id);
        if (campos.length == 2) { // OLA;<id>: ligação de uma réplica já registada
            if (chaveRegistada == null) {
                recusar(ligacao, sessao, FECHO_AUTENTICACAO, "replica " + id + " nao registada (falta o token)");
                return;
            }
            sessao.chave = chavePublica(chaveRegistada);
        } else { // OLA;<id>;<chavePublicaB64>;<token>: primeiro registo
            String chaveB64 = campos[2];
            String token = campos[3];
            if (chaveRegistada != null) {
                if (!chaveRegistada.equals(chaveB64)) {
                    recusar(ligacao, sessao, FECHO_AUTENTICACAO, "id " + id + " ja registado com outra chave");
                    return;
                }
                sessao.chave = chavePublica(chaveRegistada); // já registada com esta chave: é uma religação
            } else {
                if (!tokenValido(token)) {
                    recusar(ligacao, sessao, FECHO_AUTENTICACAO, "token invalido, expirado ou ja usado");
                    return;
                }
                PublicKey chave = chavePublica(chaveB64);
                if (chave == null) {
                    recusar(ligacao, sessao, FECHO_AUTENTICACAO, "chave publica Ed25519 invalida");
                    return;
                }
                sessao.chave = chave;
                sessao.chaveB64 = chaveB64;
                sessao.token = token;
            }
        }
        if (sessao.chave == null) {
            recusar(ligacao, sessao, FECHO_AUTENTICACAO, "chave registada de " + id + " ilegivel");
            return;
        }
        byte[] nonce = new byte[NONCE_BYTES];
        rng.nextBytes(nonce);
        sessao.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        sessao.estado = EstadoLigacao.DESAFIADA;
        ligacao.send("DESAFIO;" + sessao.nonceB64);
    }

    private void tratarProva(WebSocket ligacao, Sessao sessao, String mensagem) {
        String nonce = sessao.nonceB64;
        sessao.nonceB64 = null; // um nonce, uma tentativa: uma PROVA repetida nunca volta a ser válida
        String[] campos = mensagem.split(";", -1);
        if (campos.length != 3 || !campos[1].equals(sessao.id)) {
            recusar(ligacao, sessao, FECHO_AUTENTICACAO, "PROVA mal formada ou com outro id");
            return;
        }
        if (!verificarProva(sessao.chave, sessao.id, nonce, campos[2])) {
            recusar(ligacao, sessao, FECHO_AUTENTICACAO, "assinatura invalida");
            return;
        }
        if (sessao.token != null) { // primeiro registo: só agora o token é consumido e a réplica gravada
            String problema = registar(sessao.id, sessao.chaveB64, sessao.token);
            if (problema != null) {
                recusar(ligacao, sessao, FECHO_AUTENTICACAO, problema);
                return;
            }
            sessao.token = null;
            evento.accept("REPLICA-REGISTADA", sessao.id);
            aoRegistar.accept(sessao.id);
        }
        sessao.estado = EstadoLigacao.AUTENTICADA;
        WebSocket anterior = ligacoes.put(sessao.id, ligacao);
        if (anterior != null && anterior != ligacao) {
            anterior.close(FECHO_SUBSTITUIDA, "substituida por uma nova ligacao da mesma replica");
        }
        ligacao.send("OK;" + sessao.id);
        evento.accept("LIGADA", sessao.id + ";" + endereco(ligacao));
    }

    /** Consome o token e grava a réplica em replicas.txt; devolve null se correu bem ou o motivo da recusa. */
    private String registar(String id, String chaveB64, String token) {
        synchronized (registo) {
            String existente = registadas.get(id);
            if (existente != null) { // outra ligação registou o mesmo id entretanto
                return existente.equals(chaveB64) ? null : "id " + id + " ja registado com outra chave";
            }
            if (!consumirToken(token)) {
                return "token expirado ou ja usado";
            }
            registadas.put(id, chaveB64);
            try {
                gravarReplicas();
            } catch (IOException e) {
                registadas.remove(id);
                return "falha ao gravar replicas.txt: " + e.getMessage();
            }
            return null;
        }
    }

    private void tratarSub(WebSocket ligacao, Sessao sessao, String mensagem) {
        String[] campos = mensagem.split(";", -1);
        if (campos.length != 2) {
            recusar(ligacao, sessao, FECHO_PROTOCOLO, "SUB mal formado");
            return;
        }
        String topico = campos[1];
        if (!topico.equals(Wire.topicoReplica(sessao.id)) && !topico.equals(Wire.TOPICO_CTL)) {
            recusar(ligacao, sessao, FECHO_PROIBIDO, "SUB em " + topico + " nao permitido a " + sessao.id);
            return;
        }
        subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(ligacao);
        sessao.topicos.add(topico);
    }

    /** Fecha a ligação com o código e o motivo e regista ERRO. */
    private void recusar(WebSocket ligacao, Sessao sessao, int codigo, String motivo) {
        sessao.fechada = true;
        evento.accept("ERRO", "hub;" + endereco(ligacao) + ";id=" + (sessao.id == null ? "?" : sessao.id)
                + ";estado=" + sessao.estado + ";codigo=" + codigo + ";motivo=" + Registo.limpar(motivo));
        ligacao.close(codigo, motivo);
    }

    /**
     * Verifica a PROVA: a assinatura Ed25519, com a chave pública da réplica, de
     * "tpf-registo|" + id + "|" + nonceB64 em UTF-8. Qualquer erro (Base64 inválido, chave errada) é false.
     */
    static boolean verificarProva(PublicKey chave, String id, String nonceB64, String assinaturaB64) {
        if (chave == null || nonceB64 == null) {
            return false;
        }
        try {
            Signature verificador = Signature.getInstance("Ed25519");
            verificador.initVerify(chave);
            verificador.update((PREFIXO_PROVA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            return verificador.verify(Base64.getDecoder().decode(assinaturaB64));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            return false;
        }
    }

    /** Chave pública Ed25519 a partir da codificação X.509 em Base64, ou null se for inválida. */
    static PublicKey chavePublica(String chaveB64) {
        try {
            return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(chaveB64)));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            return null;
        }
    }

    private static String endereco(WebSocket ligacao) {
        InetSocketAddress remoto = ligacao.getRemoteSocketAddress();
        return remoto == null ? "?" : remoto.getAddress().getHostAddress() + ":" + remoto.getPort();
    }

    // ---------------------------------------------------------------------------------------------
    // replicas.txt
    // ---------------------------------------------------------------------------------------------

    /** Lê replicas.txt (id;chavePublicaB64); uma linha inválida lança IllegalStateException e recusa o arranque. */
    private void carregarReplicas() throws IOException {
        if (!Files.exists(ficheiroReplicas)) {
            return;
        }
        List<String> linhas = Files.readAllLines(ficheiroReplicas, StandardCharsets.UTF_8);
        for (int i = 0; i < linhas.size(); i++) {
            String linha = linhas.get(i).strip();
            if (linha.isEmpty()) {
                continue;
            }
            String[] campos = linha.split(";", -1);
            if (campos.length != 2 || !campos[0].matches(FORMATO_ID) || chavePublica(campos[1]) == null) {
                throw new IllegalStateException(ficheiroReplicas + ", linha " + (i + 1) + ": esperado id;chavePublicaB64");
            }
            if (registadas.putIfAbsent(campos[0], campos[1]) != null) {
                throw new IllegalStateException(ficheiroReplicas + ", linha " + (i + 1) + ": id repetido " + campos[0]);
            }
        }
    }

    /** Reescreve replicas.txt de forma atómica (temporário + ATOMIC_MOVE). Chamado com o monitor registo. */
    private void gravarReplicas() throws IOException {
        StringBuilder texto = new StringBuilder();
        for (Map.Entry<String, String> e : new TreeMap<>(registadas).entrySet()) {
            texto.append(e.getKey()).append(';').append(e.getValue()).append('\n');
        }
        try (FileChannel c = FileChannel.open(temporario,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(texto.toString().getBytes(StandardCharsets.UTF_8));
            while (buffer.hasRemaining()) {
                c.write(buffer);
            }
            c.force(true);
        }
        Files.move(temporario, ficheiroReplicas, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}
