package pt.tecnico.blockchainist.node;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateRequest;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;
import pt.tecnico.blockchainist.contract.ReadBalanceRequest;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.blockchainist.node.grpc.NodeSequencerService;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private static final Pattern ID_PATTERN = Pattern.compile("^[a-zA-Z0-9]+$");

    private static boolean debug;
    private final NodeState nodeState;
    private final NodeSequencerService sequencerService;
    private Map<String, StreamObserver<?>> pendingTransactions;

    private final Thread blockDeliveryThread;
    private int nextBlockNumber = 1;

    public NodeServiceImpl(NodeSequencerService sequencerService, NodeState nodeState, boolean debug) {
        this.sequencerService = sequencerService;
        this.nodeState = nodeState;
        this.pendingTransactions = new HashMap<>();

        BlockDelivery blockDelivery = new BlockDelivery();
        this.blockDeliveryThread = new Thread(blockDelivery);
        this.blockDeliveryThread.start();

        if (debug) {
            NodeServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
        }
    }

    // Helper method to print debug messages
    private static void debug(String debugMessage) {
        if (debug)
            System.err.println(debugMessage);
    }
    
    private static void validateId(String id, String fieldName) {
        if (id == null || id.isEmpty()) {
            throw new IllegalArgumentException(fieldName + " cannot be empty");
        }
        if (!ID_PATTERN.matcher(id).matches()) {
            throw new IllegalArgumentException(fieldName + " must be alphanumeric, got: \"" + id + "\"");
        }
    }

    // Reads the delay from gRPC context and sleeps before processing the request
    private void applyDelay() {
        Integer delaySec = DelayInterceptor.DELAY_CONTEXT_KEY.get();
        if (delaySec != null && delaySec > 0) {
            debug("Applying delay of " + delaySec + " seconds");
            try {
                Thread.sleep(delaySec * 1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                debug("Delay interrupted");
            }
        }
    }

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        applyDelay();

        // Validate inputs
        validateId(request.getUserId(), "User ID");
        validateId(request.getWalletId(), "Wallet ID");

        // Build transaction
        String transactionId = UUID.randomUUID().toString();
        Transaction transaction = Transaction.newBuilder().setCreateWallet(request).setTransactionId(transactionId).build();
        pendingTransactions.put(transactionId, responseObserver);

        // Send to sequencer
        sequencerService.broadcast(transaction);
    }

    @Override
    public void deleteWallet(DeleteWalletRequest request, StreamObserver<DeleteWalletResponse> responseObserver) {
        debug("Delete wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        applyDelay();
        
        // Validate inputs
        validateId(request.getUserId(), "User ID");
        validateId(request.getWalletId(), "Wallet ID");

        // Build transaction
        String transactionId = UUID.randomUUID().toString();
        Transaction transaction = Transaction.newBuilder().setDeleteWallet(request).setTransactionId(transactionId).build();
        pendingTransactions.put(transactionId, responseObserver);

        // Send to sequencer
        sequencerService.broadcast(transaction);
    }

    @Override
    public void transfer(TransferRequest request, StreamObserver<TransferResponse> responseObserver) {
        debug("Transfer requested: srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId()
        + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());

        applyDelay();

        // Validate inputs
        validateId(request.getSrcUserId(), "Source User ID");
        validateId(request.getSrcWalletId(), "Source Wallet ID");
        validateId(request.getDstWalletId(), "Destination Wallet ID");
        if (request.getValue() <= 0) {
            throw new IllegalArgumentException("Transfer amount must be positive: " + request.getValue());
        }

        // Build transaction
        String transactionId = UUID.randomUUID().toString();
        Transaction transaction = Transaction.newBuilder().setTransfer(request).setTransactionId(transactionId).build();
        pendingTransactions.put(transactionId, responseObserver);

        // Send to sequencer
        sequencerService.broadcast(transaction);
    }

    @Override
    public void readBalance(ReadBalanceRequest request, StreamObserver<ReadBalanceResponse> responseObserver) {
        debug("Read balance requested: walletId=" + request.getWalletId());
        Long balance = 0L;

        try {
            applyDelay();
            
            // Validate inputs
            validateId(request.getWalletId(), "Wallet ID");

            balance = nodeState.readBalance(request.getWalletId());

            ReadBalanceResponse response = ReadBalanceResponse.newBuilder().setBalance(balance).build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to read balance: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void getBlockchainState(GetBlockchainStateRequest request, StreamObserver<GetBlockchainStateResponse> responseObserver) {
        debug("Blockchain state requested");
        GetBlockchainStateResponse response = GetBlockchainStateResponse.newBuilder()
                .addAllBlocks(nodeState.getBlockchainState())
                .build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }


    public void executeBlock(Block block) {
        nodeState.addBlockToLedger(block);
        for (Transaction transaction : block.getTransactionsList()) {
            String transactionId = transaction.getTransactionId();
            try{
                nodeState.executeTransaction(transaction);

                if (pendingTransactions.containsKey(transactionId)) {
                    StreamObserver<?> responseObserver = pendingTransactions.remove(transactionId);
                    respondToPendingTransaction(transaction, responseObserver);
                }
            } catch (IllegalArgumentException e){
                System.err.println("Failed to execute transaction: " + e.getMessage());
                if (pendingTransactions.containsKey(transactionId)) {
                    StreamObserver<?> responseObserver = pendingTransactions.remove(transactionId);
                    responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
                }
            } catch (Exception e) {
                System.err.println("Error during transaction execution: " + e.getMessage());
                if (pendingTransactions.containsKey(transactionId)) {
                    StreamObserver<?> responseObserver = pendingTransactions.remove(transactionId);
                    responseObserver.onError(io.grpc.Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
                }
            }
        }
    }

    public void respondToPendingTransaction(Transaction transaction, StreamObserver<?> responseObserver) {
        switch (transaction.getOperationCase()) {
            case CREATE_WALLET:
                CreateWalletResponse createResponse = CreateWalletResponse.newBuilder().build();
                ((StreamObserver<CreateWalletResponse>) responseObserver).onNext(createResponse);
                ((StreamObserver<CreateWalletResponse>) responseObserver).onCompleted();
                break;
            case DELETE_WALLET:
                DeleteWalletResponse deleteResponse = DeleteWalletResponse.newBuilder().build();
                ((StreamObserver<DeleteWalletResponse>) responseObserver).onNext(deleteResponse);
                ((StreamObserver<DeleteWalletResponse>) responseObserver).onCompleted();
                break;
            case TRANSFER:
                TransferResponse transferResponse = TransferResponse.newBuilder().build();
                ((StreamObserver<TransferResponse>) responseObserver).onNext(transferResponse);
                ((StreamObserver<TransferResponse>) responseObserver).onCompleted();
                break;
            default:
                System.err.println("Unknown transaction type in respondToPendingTransaction");
        }
    }

    private class BlockDelivery implements Runnable {
        @Override
        public void run() {
            while (true) {
                try {
                    Block block = sequencerService.requestBlock(nextBlockNumber);

                    debug("Received block " + block.getBlockNumber());
                    executeBlock(block);
                    nextBlockNumber++;

                } catch (Exception e) {
                    System.err.println("Error delivering block: " + e.getMessage());
                }
            }
        }
    }
}
