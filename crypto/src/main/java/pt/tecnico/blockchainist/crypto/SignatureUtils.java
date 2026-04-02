package pt.tecnico.blockchainist.crypto;

import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;

public final class SignatureUtils {

    private SignatureUtils() {
    }

    public static byte[] sign(byte[] data, PrivateKey privateKey) throws Exception {
        Signature signature = Signature.getInstance("SHA256withRSA");
        signature.initSign(privateKey);
        signature.update(data);
        return signature.sign();
    }

    public static boolean verify(byte[] data, byte[] signatureValue, PublicKey publicKey) throws Exception {
        Signature signature = Signature.getInstance("SHA256withRSA");
        signature.initVerify(publicKey);
        signature.update(data);
        return signature.verify(signatureValue);
    }
}