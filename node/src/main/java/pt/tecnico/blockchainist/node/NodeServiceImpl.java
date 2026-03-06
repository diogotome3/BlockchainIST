package pt.tecnico.blockchainist.node;

import java.util.regex.Pattern;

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
import pt.tecnico.blockchainist.node.grpc.NodeSequencerService;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private static final Pattern ID_PATTERN = Pattern.compile("^[a-zA-Z0-9]+$");

    private static boolean debug;
    private final NodeState nodeState = new NodeState();
    private final NodeSequencerService sequencerService;

    private int nextSequenceToDeliver = 1;

    public NodeServiceImpl(NodeSequencerService sequencerService, boolean debug) {
        this.sequencerService = sequencerService;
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

    // Validates that an ID is non-empty and contains only alphanumeric characters
    private static void validateId(String id, String fieldName) {
        if (id == null || id.isEmpty()) {
            throw new IllegalArgumentException(fieldName + " cannot be empty");
        }
        if (!ID_PATTERN.matcher(id).matches()) {
            throw new IllegalArgumentException(fieldName + " must be alphanumeric, got: \"" + id + "\"");
        }
    }

    private synchronized void orderAndExecute(Transaction transaction) {
        int assignedSequence = sequencerService.broadcast(transaction);
        debug("Transaction assigned sequence number: " + assignedSequence);

        // Receive all transactions up to and including this one
        while (nextSequenceToDeliver <= assignedSequence) {
            Transaction deliveredTransaction = sequencerService.deliverTransaction(nextSequenceToDeliver);
            nextSequenceToDeliver++;

            // Execute the delivered transaction
            debug("Executing transaction locally");
            nodeState.executeTransaction(deliveredTransaction);
        }
    }


    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        try {
            // Validate inputs
            validateId(request.getUserId(), "User ID");
            validateId(request.getWalletId(), "Wallet ID");

            // Build transaction
            Transaction transaction = Transaction.newBuilder().setCreateWallet(request).build();

            // Send to sequencer and wait for delivery
            orderAndExecute(transaction);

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
            // Validate inputs
            validateId(request.getUserId(), "User ID");
            validateId(request.getWalletId(), "Wallet ID");

            // Build transaction
            Transaction transaction = Transaction.newBuilder().setDeleteWallet(request).build();

            // Send to sequencer and wait for delivery
            orderAndExecute(transaction);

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
            // Validate inputs
            validateId(request.getSrcUserId(), "Source User ID");
            validateId(request.getSrcWalletId(), "Source Wallet ID");
            validateId(request.getDstWalletId(), "Destination Wallet ID");
            if (request.getValue() <= 0) {
                throw new IllegalArgumentException("Transfer amount must be positive: " + request.getValue());
            }

            // Build transaction
            Transaction transaction = Transaction.newBuilder().setTransfer(request).build();

            // Send to sequencer and wait for delivery
            orderAndExecute(transaction);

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
                .addAllTransactions(nodeState.getBlockchainState())
                .build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
