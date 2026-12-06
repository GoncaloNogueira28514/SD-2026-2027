package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Chaves Ed25519 da réplica: persistência e assinatura da PROVA tal como o hub a verifica. */
class ChavesReplicaTest {

    @TempDir
    Path pasta;

    @Test
    void geraUmaVezEReutilizaDepois() throws Exception {
        ChavesReplica primeira = ChavesReplica.lerOuCriar(pasta);
        assertTrue(Files.exists(pasta.resolve(ChavesReplica.PRIVADA)));
        assertTrue(Files.exists(pasta.resolve(ChavesReplica.PUBLICA)));
        ChavesReplica segunda = ChavesReplica.lerOuCriar(pasta);
        assertEquals(primeira.publicaB64(), segunda.publicaB64());
    }

    @Test
    void provaVerificaComAChavePublicaDoOla() throws Exception {
        ChavesReplica chaves = ChavesReplica.lerOuCriar(pasta);
        String nonce = Base64.getEncoder().encodeToString(new byte[32]);
        String assinatura = chaves.assinarProva("r1", nonce);

        // o que o hub faz: chave do OLA (X.509 em Base64) e a mesma mensagem
        PublicKey publica = KeyFactory.getInstance("Ed25519")
                .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(chaves.publicaB64())));
        assertTrue(verificar(publica, "tpf-registo|r1|" + nonce, assinatura));
        assertFalse(verificar(publica, "tpf-registo|r2|" + nonce, assinatura), "outro id");
        assertFalse(verificar(publica, "tpf-registo|r1|" + Base64.getEncoder().encodeToString(new byte[31]), assinatura),
                "outro nonce");
    }

    private static boolean verificar(PublicKey chave, String mensagem, String assinaturaB64) throws Exception {
        Signature s = Signature.getInstance("Ed25519");
        s.initVerify(chave);
        s.update(mensagem.getBytes(StandardCharsets.UTF_8));
        return s.verify(Base64.getDecoder().decode(assinaturaB64));
    }
}
