package pt.tecnico.blockchainist.node.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.concurrent.TimeUnit;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.DeliverBlockRequest;
import pt.tecnico.blockchainist.contract.DeliverBlockResponse;
import pt.tecnico.blockchainist.node.domain.NodeState;

public class NodeSequencerService {

    private static boolean debug;
    private final ManagedChannel channel;
    private final SequencerServiceGrpc.SequencerServiceBlockingStub stub;


    public NodeSequencerService(String host, int port, NodeState nodeState, boolean debug) {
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

    public void broadcast(Transaction transaction) {
        debug("Broadcasting transaction to sequencer...");
        BroadcastRequest request = BroadcastRequest.newBuilder()
                .setTransaction(transaction)
                .build();
        
        stub.broadcast(request);
        debug("Transaction broadcasted to sequencer");
    }


    public Block requestBlock(int blockNumber) {
        debug("Requesting delivery of block number: " + blockNumber);
        DeliverBlockRequest request = DeliverBlockRequest.newBuilder()
                .setBlockNumber(blockNumber)
                .build();
        
        DeliverBlockResponse response = stub.deliverBlock(request);
        return response.getBlock();
    }

    public Block requestBlockWithTimeout(int blockNumber, int timeout) {
        debug("Requesting delivery of block number: " + blockNumber + " with timeout: " + timeout + " ms");
        DeliverBlockRequest request = DeliverBlockRequest.newBuilder()
                .setBlockNumber(blockNumber)
                .build();
        try {
            DeliverBlockResponse response = stub.withDeadlineAfter(timeout, java.util.concurrent.TimeUnit.MILLISECONDS).deliverBlock(request);
            return response.getBlock();
        } catch (io.grpc.StatusRuntimeException e) {
            debug("Didn't receive block within timeout");
            return null;
        }
    }


    public void shutdown() {
        channel.shutdownNow();
        try {
            if (!channel.awaitTermination(2, TimeUnit.SECONDS)) {
                System.err.println("Sequencer channel did not terminate cleanly");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }


}
