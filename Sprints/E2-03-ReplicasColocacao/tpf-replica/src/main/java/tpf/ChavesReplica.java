package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Par de chaves Ed25519 da réplica, guardado em dados-&lt;id&gt;/: a chave privada em PKCS#8
 * (chave-privada.pk8) e a pública em X.509 (chave-publica.x509), ambas só legíveis pelo dono. A chave
 * pública vai para o hub no primeiro registo; a privada nunca sai da réplica e serve para assinar o
 * desafio de cada ligação.
 */
final class ChavesReplica {

    static final String PRIVADA = "chave-privada.pk8";
    static final String PUBLICA = "chave-publica.x509";

    private final PrivateKey privada;
    private final PublicKey publica;

    private ChavesReplica(PrivateKey privada, PublicKey publica) {
        this.privada = privada;
        this.publica = publica;
    }

    /**
     * Lê o par de chaves da pasta ou, se não existir, gera um novo. A pública é gravada antes da privada,
     * por isso uma chave privada tem sempre a sua pública; uma pública sozinha é o resto de uma geração
     * interrompida e é substituída.
     */
    static ChavesReplica lerOuCriar(Path pasta) throws IOException, GeneralSecurityException {
        Path ficheiroPrivada = pasta.resolve(PRIVADA);
        Path ficheiroPublica = pasta.resolve(PUBLICA);
        KeyFactory fabrica = KeyFactory.getInstance("Ed25519");
        if (Files.exists(ficheiroPrivada)) {
            if (!Files.exists(ficheiroPublica)) {
                throw new IllegalStateException(ficheiroPrivada + " existe sem " + ficheiroPublica);
            }
            PrivateKey privada = fabrica.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(ficheiroPrivada)));
            PublicKey publica = fabrica.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(ficheiroPublica)));
            return new ChavesReplica(privada, publica);
        }
        Files.deleteIfExists(ficheiroPublica);
        KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        gravarSoParaODono(ficheiroPublica, par.getPublic().getEncoded());   // X.509 (SubjectPublicKeyInfo)
        gravarSoParaODono(ficheiroPrivada, par.getPrivate().getEncoded());  // PKCS#8
        System.out.println("Par de chaves Ed25519 gerado em " + pasta.toAbsolutePath());
        return new ChavesReplica(par.getPrivate(), par.getPublic());
    }

    /** Chave pública em X.509, codificada em Base64, como vai no OLA e em replicas.txt. */
    String publicaB64() {
        return Base64.getEncoder().encodeToString(publica.getEncoded());
    }

    /** Assinatura Ed25519 da PROVA: "tpf-registo|" + id + "|" + nonceB64, em UTF-8, devolvida em Base64. */
    String assinarProva(String id, String nonceB64) throws GeneralSecurityException {
        Signature assinatura = Signature.getInstance("Ed25519");
        assinatura.initSign(privada);
        assinatura.update((Wire.PREFIXO_PROVA + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(assinatura.sign());
    }

    PublicKey publica() {
        return publica;
    }

    /** CREATE_NEW e permissões só para o dono (POSIX: rw------- e depois r--------; Windows: ACL do dono). */
    private static void gravarSoParaODono(Path ficheiro, byte[] dados) throws IOException {
        Set<StandardOpenOption> opcoes = EnumSet.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        boolean posix = ficheiro.getFileSystem().supportedFileAttributeViews().contains("posix");
        try (FileChannel c = posix
                ? FileChannel.open(ficheiro, opcoes, PosixFilePermissions.asFileAttribute(
                        EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE)))
                : FileChannel.open(ficheiro, opcoes)) {
            ByteBuffer buffer = ByteBuffer.wrap(dados);
            while (buffer.hasRemaining()) {
                c.write(buffer);
            }
            c.force(true);
        }
        PosixFileAttributeView vistaPosix = Files.getFileAttributeView(ficheiro, PosixFileAttributeView.class);
        if (vistaPosix != null) {
            vistaPosix.setPermissions(EnumSet.of(PosixFilePermission.OWNER_READ));
            return;
        }
        AclFileAttributeView acl = Files.getFileAttributeView(ficheiro, AclFileAttributeView.class);
        if (acl == null) {
            throw new IOException("o sistema de ficheiros não suporta permissões POSIX nem ACL");
        }
        acl.setAcl(List.of(AclEntry.newBuilder()
                .setType(AclEntryType.ALLOW)
                .setPrincipal(acl.getOwner())
                .setPermissions(AclEntryPermission.READ_DATA, AclEntryPermission.READ_ATTRIBUTES,
                        AclEntryPermission.READ_NAMED_ATTRS, AclEntryPermission.READ_ACL,
                        AclEntryPermission.SYNCHRONIZE)
                .build()));
    }
}
