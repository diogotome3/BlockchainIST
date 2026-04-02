package pt.tecnico.blockchainist.node.security;

import java.security.PublicKey;
import java.util.HashMap;
import java.util.Map;
import java.util.List;

import pt.tecnico.blockchainist.crypto.KeyLoader;
import pt.tecnico.blockchainist.crypto.SignatureUtils;

public final class NodeCrypto {

    private NodeCrypto() {
    }

    public static Map<String, PublicKey> loadUserPublicKeys(List<String> userIds) throws Exception {
        Map<String, PublicKey> userPublicKeys = new HashMap<>();
        for (String userId : userIds) {
            userPublicKeys.put(userId, KeyLoader.loadPublicKey(userId + ".pub"));
        }
        return userPublicKeys;
    }

    public static PublicKey loadSequencerPublicKey() throws Exception {
        return KeyLoader.loadPublicKey("seq/Seq.pub");
    }

    public static boolean verifySignature(byte[] payload, byte[] signature, PublicKey publicKey) throws Exception {
        return SignatureUtils.verify(payload, signature, publicKey);
    }
}