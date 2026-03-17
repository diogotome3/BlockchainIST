package pt.tecnico.blockchainist.sequencer;

import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.*;
import pt.tecnico.blockchainist.sequencer.domain.SequencerState;


public class SequencerServiceImpl extends SequencerServiceGrpc.SequencerServiceImplBase {

    private static boolean debug;
    private final SequencerState sequencerState;

    public SequencerServiceImpl(boolean debug, int maxBlockSize, int blockTimeout) {
        this.sequencerState = new SequencerState(maxBlockSize, blockTimeout);
        if (debug) {
            SequencerServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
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
    public synchronized void broadcast(BroadcastRequest request, StreamObserver<BroadcastResponse> responseObserver) {
        Transaction transaction = request.getTransaction();
        debug("Broadcast received: transaction");

        sequencerState.broadcast(transaction);

        BroadcastResponse response = BroadcastResponse.newBuilder().build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void deliverBlock(DeliverBlockRequest request, StreamObserver<DeliverBlockResponse> responseObserver) {
        int blockNum = request.getBlockNumber();

        debug("DeliverBlock requested: block number " + blockNum);

        Block block = sequencerState.deliverBlock(blockNum);

        debug("Delivering block number: " + block.getBlockNumber());

        DeliverBlockResponse response = DeliverBlockResponse.newBuilder()
                .setBlock(block)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
