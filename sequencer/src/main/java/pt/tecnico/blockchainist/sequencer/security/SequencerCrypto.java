package pt.tecnico.blockchainist.sequencer.security;

import java.security.PrivateKey;

import pt.tecnico.blockchainist.crypto.KeyLoader;
import pt.tecnico.blockchainist.crypto.SignatureUtils;

public final class SequencerCrypto {

    private SequencerCrypto() {
    }

    public static PrivateKey loadSequencerPrivateKey() throws Exception {
        return KeyLoader.loadPrivateKey("Seq.priv");
    }

    public static byte[] signBlockBytes(byte[] blockBytes, PrivateKey privateKey) throws Exception {
        return SignatureUtils.sign(blockBytes, privateKey);
    }
}