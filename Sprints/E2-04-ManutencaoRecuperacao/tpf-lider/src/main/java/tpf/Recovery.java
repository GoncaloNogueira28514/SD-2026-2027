package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;

/**
 * Leitura e recuperação a partir das réplicas.
 *
 * <pre>
 * recuperar(de, ate)   /recuperar com o líder a funcionar: só lê das réplicas, nunca de selados/ nem
 *                      de registos.log
 *   1. catálogo → chunks que cobrem [de, ate]
 *   2. pedirChunk(chunkId) para cada um
 *   3. desserializa, filtra o intervalo e devolve ordenado por LSN
 *   4. chunk sem nenhuma cópia válida → ERRO e os LSN em falta
 *
 * pedirChunk(chunkId)
 *   réplicas não MORTA com o chunk, ordenadas pelo atraso dos últimos heartbeats (HeartbeatMonitor)
 *   para cada uma: FETCH;pedido;chunkId e espera DATA até ACK_TIMEOUT_MS
 *     sem resposta                     → tenta a seguinte (sem INTEGRIDADE)
 *     SHA-256(dados) ≠ chunkId          → INTEGRIDADE, tenta a seguinte   ← verificado ANTES de decifrar
 *     ChunkCrypto.open falha            → INTEGRIDADE, tenta a seguinte   (versão da chave, aad, tag GCM)
 *   uma cópia com INTEGRIDADE é retirada do catálogo e apagada (DELETE): o reconciliador repõe-na
 *
 * recuperarTudo()      arranque com master.key e replicas.txt mas sem catalogo.txt
 *   1. aceita as ligações das réplicas (autenticação do E2-03)
 *   2. MANIFESTO? em tpf-ctl, recolhe respostas durante ESPERA_MANIFESTO_MS
 *   3. aceita a versão MAIS ALTA que autentica (hash, GCM, formato, versão interna = versão anunciada)
 *   4. reconstrói o catálogo (deManifesto) e aplica os INVENTARIO das réplicas
 *   5. pedirChunk de todos os chunks
 *   6. reescreve registos.log e catalogo.txt de forma atómica; o LSN seguinte é o último recuperado + 1
 *   7. RECUPERADO;lsnDe;lsnAte;nRegistos
 * </pre>
 *
 * <p>Concorrência: recuperar e recuperarTudo correm numa thread própria (a de /recuperar, a do reconciliador
 * nas reparações ou a do arranque) e bloqueiam à espera de DATA sem segurar nenhum monitor. As respostas
 * DATA e MANIFESTO chegam pelas threads do WebSocket (onData, onManifesto) e só completam um
 * CompletableFuture ou acrescentam a uma lista sincronizada; o mapa dos pedidos é um ConcurrentHashMap.
 * Uma resposta com um pedido desconhecido (atrasada, depois do prazo) é descartada.
 */
final class Recovery {

    /** Um chunk obtido de uma réplica, já verificado (hash) e decifrado (GCM). */
    record Obtido(ChunkCrypto.Sealed selado, byte[] texto, String replica) {
    }

    /** Resultado de /recuperar. */
    record Resultado(List<Registo> registos, Set<String> replicasUsadas, List<String> integridade,
                     TreeSet<Long> emFalta, TreeSet<Long> naoCobertos) {
    }

    /** Resultado da recuperação total. */
    record ResultadoTotal(long versao, String replicaManifesto, long lsnDe, long lsnAte, int registos,
                          TreeSet<Long> emFalta) {
    }

    /** Quem reescreve registos.log (o LeaderBot) no fim da recuperação total. */
    @FunctionalInterface
    interface EscritorRegistos {
        void reescrever(List<Registo> registos) throws IOException;
    }

    /** Autor dos registos de LSN que não foi possível recuperar (para manter os LSN 1, 2, 3, ... sem saltos). */
    static final String AUTOR_PERDIDO = "(perdido)";

    private record Pendente(String replica, String chunkId, CompletableFuture<Wire.Data> futuro) {
    }

    private record Recebido(String replica, Wire.Manifesto manifesto) {
    }

    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final Replicador.Publicador hub;
    private final ChunkCrypto crypto;
    private final BiConsumer<String, String> evento;
    private final long timeoutMs;
    private final LongSupplier ultimoLsnLog;
    private final Map<String, Pendente> pedidos = new ConcurrentHashMap<>();
    private final AtomicLong contador = new AtomicLong();
    /** Manifestos recebidos durante a janela da recuperação total (null fora dela). */
    private volatile List<Recebido> recolha;

    /**
     * @param ultimoLsnLog último LSN atribuído pelo líder (para distinguir os LSN que ainda não foram selados)
     */
    Recovery(Catalog catalogo, ReplicaRegistry registry, Replicador.Publicador hub, ChunkCrypto crypto,
             BiConsumer<String, String> evento, long timeoutMs, LongSupplier ultimoLsnLog) {
        this.catalogo = catalogo;
        this.registry = registry;
        this.hub = hub;
        this.crypto = crypto;
        this.evento = evento;
        this.timeoutMs = timeoutMs;
        this.ultimoLsnLog = ultimoLsnLog;
    }

    // ---------------------------------------------------------------------------------------------
    // Recuperação parcial: /recuperar <de> <ate>
    // ---------------------------------------------------------------------------------------------

    /** Os registos do intervalo [lsnDe, lsnAte], lidos só das réplicas, ordenados por LSN. */
    List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarComDetalhe(lsnDe, lsnAte).registos();
    }

    /** Como recuperar, com as réplicas usadas, as falhas de integridade e os LSN em falta. */
    Resultado recuperarComDetalhe(long lsnDe, long lsnAte) {
        List<Registo> registos = new ArrayList<>();
        Set<String> usadas = new LinkedHashSet<>();
        List<String> integridade = new ArrayList<>();
        TreeSet<Long> emFalta = new TreeSet<>();
        TreeSet<Long> cobertos = new TreeSet<>();
        for (Catalog.EntradaCatalogo e : catalogo.chunksEntre(lsnDe, lsnAte)) {
            long de = Math.max(lsnDe, e.lsnDe);
            long ate = Math.min(lsnAte, e.lsnAte);
            for (long lsn = de; lsn <= ate; lsn++) {
                cobertos.add(lsn);
            }
            Obtido obtido = pedirChunk(e.chunkId, integridade);
            if (obtido == null) {
                evento.accept("ERRO", "recuperar;chunkId=" + e.chunkId + ";lsn=" + e.lsnDe + "-" + e.lsnAte
                        + ";nenhuma copia valida");
                for (long lsn = de; lsn <= ate; lsn++) {
                    emFalta.add(lsn);
                }
                continue;
            }
            usadas.add(obtido.replica());
            for (Registo registo : Chunk.ler(obtido.texto()).registos()) {
                if (registo.lsn() >= lsnDe && registo.lsn() <= lsnAte) {
                    registos.add(registo);
                }
            }
        }
        registos.sort(Comparator.comparingLong(Registo::lsn));
        TreeSet<Long> naoCobertos = new TreeSet<>();
        long ultimo = Math.min(lsnAte, ultimoLsnLog.getAsLong());
        for (long lsn = Math.max(1, lsnDe); lsn <= ultimo; lsn++) {
            if (!cobertos.contains(lsn)) {
                naoCobertos.add(lsn); // ainda no chunk aberto ou à espera de entrar no catálogo
            }
        }
        evento.accept("RECUPERAR", lsnDe + "-" + lsnAte + ";registos=" + registos.size() + ";replicas="
                + String.join(",", usadas) + ";integridade=" + integridade.size() + ";em-falta=" + emFalta.size());
        return new Resultado(registos, usadas, integridade, emFalta, naoCobertos);
    }

    /** pedirChunk sem recolher as falhas de integridade. */
    Obtido pedirChunk(String chunkId) {
        return pedirChunk(chunkId, new ArrayList<>());
    }

    /**
     * Pede o chunk às réplicas não MORTA que o têm, da mais pontual para a menos pontual, até obter uma
     * cópia que passe no hash (verificado antes de decifrar) e na autenticação GCM. Devolve null se nenhuma
     * servir. Cada falha de integridade é acrescentada a integridade como "chunkId@replica".
     */
    Obtido pedirChunk(String chunkId, List<String> integridade) {
        Catalog.EntradaCatalogo entrada = catalogo.entrada(chunkId);
        long tamanho = entrada == null ? 0 : entrada.tamanho;
        for (String replica : registry.ordenarPorResposta(catalogo.copiasNaoMortas(chunkId, registry))) {
            Wire.Data data = fetch(replica, chunkId);
            if (data == null) {
                evento.accept("FETCH-SEM-RESPOSTA", chunkId + " " + replica);
                continue;
            }
            // 1. integridade pelo hash, ANTES de decifrar: barato e não precisa da chave
            String hash;
            try {
                hash = ChunkCrypto.sha256Hex(data.dados());
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException("o JDK não tem SHA-256", e);
            }
            if (!hash.equals(chunkId)) {
                integridade(chunkId, replica, tamanho, "hash-difere", integridade);
                continue;
            }
            // 2. autenticidade: versão da chave, aad (versão, salt, nonce) e tag GCM, que só o líder verifica
            ChunkCrypto.Sealed selado = new ChunkCrypto.Sealed(chunkId, data.versaoChave(), data.salt(), data.nonce(),
                    data.dados());
            try {
                byte[] texto = crypto.open(selado);
                return new Obtido(selado, texto, replica);
            } catch (GeneralSecurityException e) {
                integridade(chunkId, replica, tamanho, "autenticacao", integridade);
            }
        }
        return null;
    }

    /** Resultado da verificação de uma cópia (reconciliador). */
    enum Verificacao { OK, INTEGRIDADE, SEM_RESPOSTA }

    /**
     * Lê a cópia do chunk que está na réplica indicada e confere-a como em pedirChunk: hash antes de decifrar,
     * depois a tag GCM. Uma cópia adulterada dá INTEGRIDADE e é retirada do catálogo e apagada (o
     * reconciliador repõe-na na ronda seguinte).
     */
    Verificacao verificarCopia(String chunkId, String replica) {
        Catalog.EntradaCatalogo entrada = catalogo.entrada(chunkId);
        long tamanho = entrada == null ? 0 : entrada.tamanho;
        Wire.Data data = fetch(replica, chunkId);
        if (data == null) {
            return Verificacao.SEM_RESPOSTA;
        }
        try {
            if (!ChunkCrypto.sha256Hex(data.dados()).equals(chunkId)) {
                integridade(chunkId, replica, tamanho, "hash-difere", new ArrayList<>());
                return Verificacao.INTEGRIDADE;
            }
            crypto.open(new ChunkCrypto.Sealed(chunkId, data.versaoChave(), data.salt(), data.nonce(), data.dados()));
            return Verificacao.OK;
        } catch (GeneralSecurityException e) {
            integridade(chunkId, replica, tamanho, "autenticacao", new ArrayList<>());
            return Verificacao.INTEGRIDADE;
        }
    }

    /** FETCH a uma réplica e espera pelo DATA até timeoutMs; null se não responder. */
    private Wire.Data fetch(String replica, String chunkId) {
        String pedido = "f" + contador.incrementAndGet();
        CompletableFuture<Wire.Data> futuro = new CompletableFuture<>();
        pedidos.put(pedido, new Pendente(replica, chunkId, futuro));
        try {
            int entregues = hub.publish(Wire.topicoReplica(replica), new Wire.Fetch(pedido, chunkId).encode());
            if (entregues == 0) {
                return null;
            }
            return futuro.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException | TimeoutException e) {
            return null;
        } finally {
            pedidos.remove(pedido);
        }
    }

    /** INTEGRIDADE: a cópia é retirada do catálogo e apagada da réplica, para o reconciliador a repor. */
    private void integridade(String chunkId, String replica, long tamanho, String motivo, List<String> lista) {
        evento.accept("INTEGRIDADE", chunkId + ";" + replica + ";" + motivo);
        lista.add(chunkId + "@" + replica);
        if (catalogo.removerReplica(chunkId, replica)) {
            hub.publish(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
            registry.descontar(replica, tamanho);
        }
    }

    /** DATA vindo de uma réplica: completa o pedido correspondente, se ainda estiver à espera e for dela. */
    void onData(String idLigacao, Wire.Data data) {
        Pendente p = pedidos.get(data.pedido());
        if (p == null || !p.replica().equals(idLigacao) || !p.chunkId().equals(data.chunkId())) {
            evento.accept("DATA-IGNORADO", data.chunkId() + " " + idLigacao + " pedido=" + data.pedido());
            return;
        }
        p.futuro().complete(data);
    }

    /** MANIFESTO vindo de uma réplica (resposta a MANIFESTO?): só conta durante a recuperação total. */
    void onManifesto(String idLigacao, Wire.Manifesto manifesto) {
        List<Recebido> lista = recolha;
        if (lista == null) {
            return;
        }
        synchronized (lista) { // o MANIFESTO? repete-se a cada segundo: guarda uma resposta por réplica e manifesto
            for (Recebido rec : lista) {
                if (rec.replica().equals(idLigacao) && rec.manifesto().chunkId().equals(manifesto.chunkId())
                        && rec.manifesto().versao() == manifesto.versao()) {
                    return;
                }
            }
            lista.add(new Recebido(idLigacao, manifesto));
        }
        evento.accept("MANIFESTO-RECEBIDO", manifesto.versao() + ";" + idLigacao);
    }

    // ---------------------------------------------------------------------------------------------
    // Recuperação total: recuperarTudo()
    // ---------------------------------------------------------------------------------------------

    /**
     * Reconstrói catalogo.txt e registos.log a partir dos manifestos e dos inventários das réplicas. O hub
     * já tem de estar a aceitar ligações e o reconciliador ainda não pode estar a correr.
     *
     * @throws IllegalStateException se nenhum manifesto autenticar (o arranque é recusado e catalogo.txt
     *                               não é criado, para a recuperação se poder repetir)
     */
    ResultadoTotal recuperarTudo(Reconciler reconciler, Desafios desafios, EscritorRegistos escritor,
                                 long esperaManifestoMs) throws IOException, InterruptedException {
        evento.accept("RECUPERACAO", "inicio;esperaManifesto=" + esperaManifestoMs + "ms");

        // 2. MANIFESTO? em tpf-ctl, repetido a cada segundo para apanhar as réplicas que ligam durante a janela
        List<Recebido> recebidos = Collections.synchronizedList(new ArrayList<>());
        recolha = recebidos;
        String pedidoManifesto = "m" + contador.incrementAndGet();
        long fim = System.nanoTime() / 1_000_000 + esperaManifestoMs;
        long agora;
        while ((agora = System.nanoTime() / 1_000_000) < fim) {
            hub.publish(Wire.TOPICO_CTL, new Wire.PedidoManifesto(pedidoManifesto).encode());
            Thread.sleep(Math.min(1000, fim - agora));
        }
        recolha = null;
        List<Recebido> lista;
        synchronized (recebidos) {
            lista = new ArrayList<>(recebidos);
        }

        // 3. a versão mais alta que autentica (com a falha 5, o primeiro que autentica)
        boolean primeiro = Wire.falha("primeiro-manifesto");
        List<Recebido> ordem = new ArrayList<>(lista);
        if (!primeiro) {
            ordem.sort(Comparator.comparingLong((Recebido rec) -> rec.manifesto().versao()).reversed());
        }
        Catalog escolhido = null;
        Recebido origem = null;
        long maiorAutenticada = 0;
        for (Recebido rec : ordem) {
            Catalog c = abrirManifesto(rec);
            if (c == null) {
                continue;
            }
            maiorAutenticada = Math.max(maiorAutenticada, rec.manifesto().versao());
            if (escolhido == null) {
                escolhido = c;
                origem = rec;
            } else if (rec.manifesto().versao() != origem.manifesto().versao()) {
                evento.accept("MANIFESTO-IGNORADO", rec.manifesto().versao() + ";" + rec.replica() + ";"
                        + (rec.manifesto().versao() < origem.manifesto().versao() ? "antigo" : "mais-recente(falha 5)"));
            }
        }
        if (escolhido == null) {
            throw new IllegalStateException("recuperação total impossível: " + lista.size()
                    + " manifestos recebidos e nenhum autentica com a master.key");
        }
        evento.accept("MANIFESTO-ESCOLHIDO", origem.manifesto().versao() + ";" + origem.replica() + ";chunks="
                + escolhido.entradas().size() + (primeiro ? ";falha=primeiro-manifesto" : ""));

        // 4. catálogo do manifesto + INVENTARIO de todas as réplicas, para as alterações posteriores à versão
        catalogo.restaurar(escolhido);
        reconciler.ativarInventario();
        hub.publish(Wire.TOPICO_CTL, new Wire.PedidoInventario("r" + contador.incrementAndGet()).encode());
        Thread.sleep(timeoutMs); // as respostas são aplicadas por Reconciler.onInventario, nas threads do WebSocket

        // 5. todos os chunks do catálogo, por ordem de LSN
        TreeMap<Long, Registo> porLsn = new TreeMap<>();
        TreeSet<Long> emFalta = new TreeSet<>();
        List<String> integridade = new ArrayList<>();
        List<Catalog.EntradaCatalogo> entradas = catalogo.entradas();
        entradas.sort(Comparator.comparingLong(e -> e.lsnDe));
        for (Catalog.EntradaCatalogo e : entradas) {
            Obtido obtido = pedirChunk(e.chunkId, integridade);
            if (obtido == null) {
                evento.accept("ERRO", "recuperarTudo;chunkId=" + e.chunkId + ";lsn=" + e.lsnDe + "-" + e.lsnAte
                        + ";nenhuma copia valida");
                for (long lsn = e.lsnDe; lsn <= e.lsnAte; lsn++) {
                    emFalta.add(lsn);
                }
                continue;
            }
            for (Registo registo : Chunk.ler(obtido.texto()).registos()) {
                porLsn.put(registo.lsn(), registo);
            }
            desafios.gerarSeFaltar(e.chunkId, obtido.selado().ciphertext);
        }

        // 6. registos.log sem saltos (LSN perdidos ficam marcados) e catalogo.txt, de forma atómica
        long ultimo = Math.max(porLsn.isEmpty() ? 0 : porLsn.lastKey(), catalogo.ultimoLsn());
        List<Registo> registos = new ArrayList<>();
        for (long lsn = 1; lsn <= ultimo; lsn++) {
            Registo registo = porLsn.get(lsn);
            if (registo == null) {
                emFalta.add(lsn);
                registo = new Registo(lsn, 0, AUTOR_PERDIDO, "recuperacao", "");
            }
            registos.add(registo);
        }
        escritor.reescrever(registos);
        catalogo.ativarPersistencia();
        reconciler.definirVersaoMinima(maiorAutenticada);

        // 7. RECUPERADO
        long lsnDe = porLsn.isEmpty() ? 0 : porLsn.firstKey();
        long lsnAte = porLsn.isEmpty() ? 0 : porLsn.lastKey();
        evento.accept("RECUPERADO", lsnDe + ";" + lsnAte + ";" + porLsn.size()
                + (emFalta.isEmpty() ? "" : ";em-falta=" + intervalos(emFalta)));
        return new ResultadoTotal(origem.manifesto().versao(), origem.replica(), lsnDe, lsnAte, porLsn.size(), emFalta);
    }

    /**
     * Abre um manifesto recebido: hash antes de decifrar, depois a autenticação GCM com a master key, o
     * formato (magia TPFM) e a versão interna, que tem de ser igual à anunciada. Devolve null (e regista
     * MANIFESTO-IGNORADO) se alguma verificação falhar: manifestos adulterados, forjados ou re-etiquetados.
     */
    private Catalog abrirManifesto(Recebido rec) {
        Wire.Manifesto m = rec.manifesto();
        String motivo;
        try {
            if (!ChunkCrypto.sha256Hex(m.dados()).equals(m.chunkId())) {
                motivo = "hash-difere";
            } else {
                byte[] texto = crypto.open(new ChunkCrypto.Sealed(m.chunkId(), m.versaoChave(), m.salt(), m.nonce(),
                        m.dados()));
                Catalog c = Catalog.deManifesto(texto);
                if (c.versaoManifesto() == m.versao()) {
                    return c;
                }
                motivo = "versao-adulterada(interna=" + c.versaoManifesto() + ")";
            }
        } catch (GeneralSecurityException e) {
            motivo = "nao-autentica";
        } catch (IllegalArgumentException e) {
            motivo = "formato";
        }
        evento.accept("MANIFESTO-IGNORADO", m.versao() + ";" + rec.replica() + ";" + motivo);
        return null;
    }

    /** {1, 2, 3, 7, 8} -> "1-3, 7-8". */
    static String intervalos(Collection<Long> lsns) {
        if (lsns.isEmpty()) {
            return "";
        }
        TreeSet<Long> ordenados = new TreeSet<>(lsns);
        StringBuilder texto = new StringBuilder();
        long inicio = ordenados.first();
        long anterior = inicio;
        for (long lsn : ordenados.tailSet(inicio, false)) {
            if (lsn != anterior + 1) {
                texto.append(inicio == anterior ? inicio : inicio + "-" + anterior).append(", ");
                inicio = lsn;
            }
            anterior = lsn;
        }
        return texto.append(inicio == anterior ? inicio : inicio + "-" + anterior).toString();
    }
}
