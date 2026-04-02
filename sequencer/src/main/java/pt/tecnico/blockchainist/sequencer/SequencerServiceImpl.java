package pt.tecnico.blockchainist.sequencer;

import java.security.PrivateKey;

import com.google.protobuf.ByteString;

import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.*;
import pt.tecnico.blockchainist.sequencer.domain.SequencerState;
import pt.tecnico.blockchainist.sequencer.security.SequencerCrypto;


public class SequencerServiceImpl extends SequencerServiceGrpc.SequencerServiceImplBase {

    private static boolean debug;
    private final SequencerState sequencerState;
    private final PrivateKey sequencerPrivateKey;

    public SequencerServiceImpl(boolean debug, int maxBlockSize, int blockTimeout) {
        if (debug) {
            SequencerServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
        }
        this.sequencerState = new SequencerState(maxBlockSize, blockTimeout);
        try {
            this.sequencerPrivateKey = SequencerCrypto.loadSequencerPrivateKey();
            debug("Sequencer private key loaded successfully");
        } catch (Exception e) {
            throw new RuntimeException("Failed to load sequencer private key", e);
        }
    }

    private static void debug(String debugMessage) {
        if (debug)
            System.err.println(debugMessage);
    }

    public void shutdown() {
        sequencerState.shutdownScheduler();
    }

    @Override
    public void broadcast(BroadcastRequest request, StreamObserver<BroadcastResponse> responseObserver) {
        SignedTransaction signedTransaction = request.getSignedTransaction();
        debug("Broadcast received: transaction");

        sequencerState.broadcast(signedTransaction);

        BroadcastResponse response = BroadcastResponse.newBuilder().build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void deliverBlock(DeliverBlockRequest request, StreamObserver<DeliverBlockResponse> responseObserver) {
        int blockNum = request.getBlockNumber();

        debug("DeliverBlock requested: block number " + blockNum);

        Block block = sequencerState.deliverBlock(blockNum);

        SignedBlock signedBlock;
        try {
            byte[] signatureBytes = SequencerCrypto.signBlockBytes(block.toByteArray(), sequencerPrivateKey);
            Signature signature = Signature.newBuilder()
                .setSignerId("Seq")
                .setSignatureValue(ByteString.copyFrom(signatureBytes))
                .build();

            signedBlock = SignedBlock.newBuilder()
                .setBlock(block)
                .setSignature(signature)
                .build();
            debug("Block number " + block.getBlockNumber() + " signed successfully");
        } catch (Exception e) {
            responseObserver.onError(io.grpc.Status.INTERNAL
                .withDescription("Failed to sign block")
                .withCause(e)
                .asRuntimeException());
            return;
        }

        debug("Delivering block number: " + block.getBlockNumber());

        DeliverBlockResponse response = DeliverBlockResponse.newBuilder()
                .setSignedBlock(signedBlock)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
