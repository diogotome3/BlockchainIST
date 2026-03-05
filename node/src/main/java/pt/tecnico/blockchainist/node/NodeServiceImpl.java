package pt.tecnico.blockchainist.node;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.*;
import pt.tecnico.blockchainist.node.domain.NodeState;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private NodeState nodeState = new NodeState();
    private static boolean debug;

    // Sequencer connection
    private final ManagedChannel sequencerChannel;
    private final SequencerServiceGrpc.SequencerServiceBlockingStub sequencerStub;
    private int nextSequenceToDeliver = 1;

    public NodeServiceImpl(String sequencerHost, int sequencerPort, boolean debug) {
        if (debug) {
            NodeServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
        }

        // Connect to sequencer
        this.sequencerChannel = ManagedChannelBuilder
                .forAddress(sequencerHost, sequencerPort)
                .usePlaintext()
                .build();
        this.sequencerStub = SequencerServiceGrpc.newBlockingStub(sequencerChannel);

        debug("Connected to sequencer at " + sequencerHost + ":" + sequencerPort);
    }

    /** Helper method to print debug messages. */
    private static void debug(String debugMessage) {
        if (debug)
            System.err.println(debugMessage);
    }

    private synchronized void broadcastAndWaitForDelivery(Transaction transaction) {
        debug("Broadcasting transaction to sequencer");

        // Send transaction to sequencer
        BroadcastRequest broadcastRequest = BroadcastRequest.newBuilder()
                .setTransaction(transaction)
                .build();

        BroadcastResponse broadcastResponse = sequencerStub.broadcast(broadcastRequest);
        int assignedSequence = broadcastResponse.getSequenceNumber();

        debug("Transaction assigned sequence number: " + assignedSequence);

        // Deliver all transactions up to and including this one
        while (nextSequenceToDeliver <= assignedSequence) {
            debug("Delivering transaction with sequence number: " + nextSequenceToDeliver);

            DeliverTransactionRequest deliverRequest = DeliverTransactionRequest.newBuilder()
                    .setSequenceNumber(nextSequenceToDeliver)
                    .build();

            DeliverTransactionResponse deliverResponse = sequencerStub.deliverTransaction(deliverRequest);
            Transaction deliveredTransaction = deliverResponse.getTransaction();

            // Execute the delivered transaction
            executeTransaction(deliveredTransaction);

            nextSequenceToDeliver++;
        }
    }

    private void executeTransaction(Transaction transaction) {
        debug("Executing transaction locally");

        if (transaction.hasCreateWallet()) {
            CreateWalletRequest req = transaction.getCreateWallet();
            nodeState.createWallet(req.getUserId(), req.getWalletId());
        } else if (transaction.hasDeleteWallet()) {
            DeleteWalletRequest req = transaction.getDeleteWallet();
            nodeState.deleteWallet(req.getUserId(), req.getWalletId());
        } else if (transaction.hasTransfer()) {
            TransferRequest req = transaction.getTransfer();
            nodeState.transfer(req.getSrcUserId(), req.getSrcWalletId(),
                             req.getDstWalletId(), req.getValue());
        }

        nodeState.addTransactionToLedger(transaction);
    }

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        try {
            // Validate first (will throw exception if invalid)
            synchronized (nodeState) {
                nodeState.validateCreateWallet(request.getUserId(), request.getWalletId());
            }

            // Build transaction
            Transaction transaction = Transaction.newBuilder()
                    .setCreateWallet(request)
                    .build();

            // Send to sequencer and wait for delivery
            broadcastAndWaitForDelivery(transaction);

            CreateWalletResponse response = CreateWalletResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to create wallet: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            System.err.println("Error during create wallet: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void deleteWallet(DeleteWalletRequest request, StreamObserver<DeleteWalletResponse> responseObserver) {
        debug("Delete wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        try {
            synchronized (nodeState) {
                nodeState.validateDeleteWallet(request.getUserId(), request.getWalletId());
            }

            Transaction transaction = Transaction.newBuilder()
                    .setDeleteWallet(request)
                    .build();

            broadcastAndWaitForDelivery(transaction);

            DeleteWalletResponse response = DeleteWalletResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to delete wallet: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            System.err.println("Error during delete wallet: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void transfer(TransferRequest request, StreamObserver<TransferResponse> responseObserver) {
        debug("Transfer requested: srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId()
        + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());

        try {
            synchronized (nodeState) {
                nodeState.validateTransfer(request.getSrcUserId(), request.getSrcWalletId(),
                        request.getDstWalletId(), request.getValue());
            }

            Transaction transaction = Transaction.newBuilder()
                    .setTransfer(request)
                    .build();

            broadcastAndWaitForDelivery(transaction);

            TransferResponse response = TransferResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (IllegalArgumentException e) {
            System.err.println("Failed to transfer: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Exception e) {
            System.err.println("Error during transfer: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void readBalance(ReadBalanceRequest request, StreamObserver<ReadBalanceResponse> responseObserver) {
        debug("Read balance requested: walletId=" + request.getWalletId());
        Long balance = 0L;

        try {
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
                .addAllTransactions(nodeState.getBlockchainState())
                .build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
