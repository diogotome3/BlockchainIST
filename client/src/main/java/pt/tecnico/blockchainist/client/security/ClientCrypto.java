package pt.tecnico.blockchainist.client.security;

import java.security.PrivateKey;

import pt.tecnico.blockchainist.crypto.KeyLoader;
import pt.tecnico.blockchainist.crypto.SignatureUtils;

public final class ClientCrypto {

    private ClientCrypto() {
    }

    public static PrivateKey loadUserPrivateKey(String userId) throws Exception {
        return KeyLoader.loadPrivateKey(userId + ".priv");
    }

    public static byte[] signTransactionBytes(byte[] transactionBytes, PrivateKey privateKey) throws Exception {
        return SignatureUtils.sign(transactionBytes, privateKey);
    }
}