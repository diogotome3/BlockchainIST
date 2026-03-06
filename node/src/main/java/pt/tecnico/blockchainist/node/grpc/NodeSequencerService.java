package pt.tecnico.blockchainist.node.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.DeliverTransactionRequest;
import pt.tecnico.blockchainist.contract.DeliverTransactionResponse;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc;
import pt.tecnico.blockchainist.contract.Transaction;

public class NodeSequencerService {

    private static boolean debug;
    private final ManagedChannel channel;
    private final SequencerServiceGrpc.SequencerServiceBlockingStub stub;

    public NodeSequencerService(String host, int port, boolean debug) {
        if (debug) {
            NodeSequencerService.debug = true;
            System.err.println("Debug mode enabled");
        }
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.stub = SequencerServiceGrpc.newBlockingStub(channel);
        debug("NodeSequencerService initialized with host: " + host + ", port: " + port);
    }

    private static void debug(String debugMessage) {
        if (debug)
            System.err.println(debugMessage);   
    }

    public int broadcast(Transaction transaction) {
        debug("Broadcasting transaction to sequencer...");
        BroadcastRequest request = BroadcastRequest.newBuilder()
                .setTransaction(transaction)
                .build();
        
        BroadcastResponse response = stub.broadcast(request);
        return response.getSequenceNumber();
    }

    public Transaction deliverTransaction(int sequenceNumber) {
        debug("Requesting delivery of sequence number: " + sequenceNumber);
        DeliverTransactionRequest request = DeliverTransactionRequest.newBuilder()
                .setSequenceNumber(sequenceNumber)
                .build();
        
        DeliverTransactionResponse response = stub.deliverTransaction(request);
        return response.getTransaction();
    }

    public void shutdown() {
        channel.shutdown();
    }
}