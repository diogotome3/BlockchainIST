package pt.tecnico.blockchainist.sequencer;

import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.DeliverTransactionRequest;
import pt.tecnico.blockchainist.contract.DeliverTransactionResponse;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.sequencer.domain.SequencerState;


public class SequencerServiceImpl extends SequencerServiceGrpc.SequencerServiceImplBase {

    private static boolean debug;
    private final SequencerState sequencerState = new SequencerState();

    public SequencerServiceImpl(boolean debug) {
        if (debug) {
            SequencerServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
        }
    }

    private static void debug(String debugMessage) {
        if (debug)
            System.err.println(debugMessage);
    }

    @Override
    public synchronized void broadcast(BroadcastRequest request, StreamObserver<BroadcastResponse> responseObserver) {
        Transaction transaction = request.getTransaction();

        debug("Broadcast received: transaction");

        int sequenceNumber = sequencerState.broadcast(transaction);
        debug("Transaction assigned sequence number: " + sequenceNumber);

        // Send response with sequence number
        BroadcastResponse response = BroadcastResponse.newBuilder()
                .setSequenceNumber(sequenceNumber)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public synchronized void deliverTransaction(DeliverTransactionRequest request, StreamObserver<DeliverTransactionResponse> responseObserver) {
        int sequenceNumber = request.getSequenceNumber();

        debug("DeliverTransaction requested: sequence number " + sequenceNumber);

        // Check if sequence number is valid
        if (sequenceNumber < 1 || sequenceNumber > sequencerState.getTransactionCount()) {
            debug("Invalid sequence number: " + sequenceNumber);
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT
                    .withDescription("Invalid sequence number: " + sequenceNumber)
                    .asRuntimeException());
            return;
        }

        // Get transaction
        Transaction transaction = sequencerState.getTransaction(sequenceNumber);

        debug("Delivering transaction with sequence number: " + sequenceNumber);

        // Send response with transaction
        DeliverTransactionResponse response = DeliverTransactionResponse.newBuilder()
                .setTransaction(transaction)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
