package pt.tecnico.blockchainist.node;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateRequest;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.NodeServiceGrpc;
import pt.tecnico.blockchainist.contract.ReadBalanceRequest;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.contract.BroadcastRequest;
import pt.tecnico.blockchainist.contract.BroadcastResponse;
import pt.tecnico.blockchainist.contract.DeliverTransactionRequest;
import pt.tecnico.blockchainist.contract.DeliverTransactionResponse;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.SequencerServiceGrpc;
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

            nextSequenceToDeliver++;

            // Execute the delivered transaction
            executeTransaction(deliveredTransaction);
        }
    }

    private void executeTransaction(Transaction transaction) {
        debug("Executing transaction locally");

        if (transaction.hasCreateWallet()) {
            CreateWalletRequest request = transaction.getCreateWallet();
            nodeState.addTransactionToLedger(transaction);
            // Validate
            synchronized (nodeState) {
                nodeState.validateCreateWallet(request.getUserId(), request.getWalletId());
            }
            // Execute
            nodeState.createWallet(request.getUserId(), request.getWalletId());

        } else if (transaction.hasDeleteWallet()) {
            DeleteWalletRequest request = transaction.getDeleteWallet();
            nodeState.addTransactionToLedger(transaction);
            synchronized (nodeState) {
                nodeState.validateDeleteWallet(request.getUserId(), request.getWalletId());
            }
            nodeState.deleteWallet(request.getUserId(), request.getWalletId());

        } else if (transaction.hasTransfer()) {
            TransferRequest request = transaction.getTransfer();
            nodeState.addTransactionToLedger(transaction);
            synchronized (nodeState) {
                nodeState.validateTransfer(request.getSrcUserId(), request.getSrcWalletId(),
                        request.getDstWalletId(), request.getValue());
            }
            nodeState.transfer(request.getSrcUserId(), request.getSrcWalletId(),
                             request.getDstWalletId(), request.getValue());
        }

    }

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        try {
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
