package pt.tecnico.blockchainist.node;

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
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.node.domain.NodeState;
import pt.tecnico.grpc.NodeSequencerService;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private final NodeState nodeState = new NodeState();
    private static boolean debug;
    // Sequencer service
    private final NodeSequencerService sequencerService;

    private int nextSequenceToDeliver = 1;

    public NodeServiceImpl(NodeSequencerService sequencerService, boolean debug) {
        this.sequencerService = sequencerService;
        if (debug) {
            NodeServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
        }
    }

    /** Helper method to print debug messages. */
    private static void debug(String debugMessage) {
        if (debug)
            System.err.println(debugMessage);
    }

    private synchronized void broadcastAndWaitForDelivery(Transaction transaction) {
        debug("Broadcasting transaction to sequencer");

        int assignedSequence = sequencerService.broadcast(transaction);
        debug("Transaction assigned sequence number: " + assignedSequence);

        // Deliver all transactions up to and including this one
        while (nextSequenceToDeliver <= assignedSequence) {
            debug("Delivering transaction with sequence number: " + nextSequenceToDeliver);

            Transaction deliveredTransaction = sequencerService.deliverTransaction(nextSequenceToDeliver);
            nextSequenceToDeliver++;

            // Execute the delivered transaction
            executeTransaction(deliveredTransaction);
        }
    }

    private void executeTransaction(Transaction transaction) {
        debug("Executing transaction locally");

        nodeState.addTransactionToLedger(transaction);

        if (transaction.hasCreateWallet()) {
            CreateWalletRequest request = transaction.getCreateWallet();
            // Validate
            synchronized (nodeState) {
                nodeState.validateCreateWallet(request.getUserId(), request.getWalletId());
            }
            // Execute
            nodeState.createWallet(request.getUserId(), request.getWalletId());

        } else if (transaction.hasDeleteWallet()) {
            DeleteWalletRequest request = transaction.getDeleteWallet();
            synchronized (nodeState) {
                nodeState.validateDeleteWallet(request.getUserId(), request.getWalletId());
            }
            nodeState.deleteWallet(request.getUserId(), request.getWalletId());

        } else if (transaction.hasTransfer()) {
            TransferRequest request = transaction.getTransfer();
            synchronized (nodeState) {
                nodeState.validateTransfer(request.getSrcUserId(), request.getSrcWalletId(), request.getDstWalletId(), request.getValue());
            }
            nodeState.transfer(request.getSrcUserId(), request.getSrcWalletId(), request.getDstWalletId(), request.getValue());
        }
    }

    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        try {
            // Build transaction
            Transaction transaction = Transaction.newBuilder().setCreateWallet(request).build();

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
            // Build transaction
            Transaction transaction = Transaction.newBuilder().setDeleteWallet(request).build();

            // Send to sequencer and wait for delivery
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
            // Build transaction
            Transaction transaction = Transaction.newBuilder().setTransfer(request).build();

            // Send to sequencer and wait for delivery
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
