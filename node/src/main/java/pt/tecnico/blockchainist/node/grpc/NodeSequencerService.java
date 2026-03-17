package pt.tecnico.blockchainist.node.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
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

    // Não está a receber a resposta do sequenciador, é preciso?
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


    public void shutdown() {
        channel.shutdown();
    }


}
