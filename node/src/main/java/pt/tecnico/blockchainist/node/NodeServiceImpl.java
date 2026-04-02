package pt.tecnico.blockchainist.node;

import java.security.PublicKey;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
import pt.tecnico.blockchainist.node.security.NodeCrypto;
import pt.tecnico.blockchainist.contract.Signature;
import pt.tecnico.blockchainist.contract.SignedTransaction;
import pt.tecnico.blockchainist.contract.SignedBlock;

public class NodeServiceImpl extends NodeServiceGrpc.NodeServiceImplBase {

    private static final Pattern ID_PATTERN = Pattern.compile("^[a-zA-Z0-9]+$");

    private static boolean debug;
    private final NodeState nodeState;
    private final NodeSequencerService sequencerService;
    private Map<String, PendingRequest> pendingTransactions; // transactionId -> PendingRequest
    private static Map<String, PublicKey> publicKeys = new ConcurrentHashMap<>(); // userId -> PublicKey
    private static PublicKey sequencerPublicKey;

    private final Thread blockDeliveryThread;
    private int nextBlockNumber = 1;
    private volatile boolean shuttingDown = false;

    public NodeServiceImpl(NodeSequencerService sequencerService, NodeState nodeState, boolean debug) {
        if (debug) {
            NodeServiceImpl.debug = true;
            System.err.println("Debug mode enabled");
        }
        this.sequencerService = sequencerService;
        this.nodeState = nodeState;
        this.pendingTransactions = new ConcurrentHashMap<>(); 
        try {
            publicKeys = NodeCrypto.loadUserPublicKeys(nodeState.getUserIds());
            debug("Public keys loaded");
        } catch (Exception e) {
            throw new RuntimeException("Failed to load user public keys: " + e.getMessage(), e);
        }
        try {
            sequencerPublicKey = NodeCrypto.loadSequencerPublicKey();
            debug("Sequencer public key loaded");
        } catch (Exception e) {
            throw new RuntimeException("Failed to load sequencer public key: " + e.getMessage(), e);
        }

        BlockDelivery blockDelivery = new BlockDelivery();
        this.blockDeliveryThread = new Thread(blockDelivery);
        this.blockDeliveryThread.start();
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

    private Transaction buildCreateWalletTransaction(CreateWalletRequest request) {
        CreateWalletRequest unsignedRequest = request.toBuilder().clearSignature().build();
        return Transaction.newBuilder()
            .setTransactionId(unsignedRequest.getTransactionId())
            .setCreateWallet(unsignedRequest)
            .build();
    }

    private Transaction buildDeleteWalletTransaction(DeleteWalletRequest request) {
        DeleteWalletRequest unsignedRequest = request.toBuilder().clearSignature().build();
        return Transaction.newBuilder()
            .setTransactionId(unsignedRequest.getTransactionId())
            .setDeleteWallet(unsignedRequest)
            .build();
    }

    private Transaction buildTransferTransaction(TransferRequest request) {
        TransferRequest unsignedRequest = request.toBuilder().clearSignature().build();
        return Transaction.newBuilder()
            .setTransactionId(unsignedRequest.getTransactionId())
            .setTransfer(unsignedRequest)
            .build();
    }

    private void verifyClientSignature(Transaction tx, Signature sig, String expectedSigner) throws io.grpc.StatusRuntimeException {
        if (!sig.getSignerId().equals(expectedSigner)) {
            throw io.grpc.Status.UNAUTHENTICATED.withDescription("Signer does not match request user").asRuntimeException();
        }
        PublicKey key = publicKeys.get(sig.getSignerId());
        if (key == null) {
            throw io.grpc.Status.UNAUTHENTICATED.withDescription("Unknown signer public key").asRuntimeException();
        }
        boolean ok;
        try {
            ok = NodeCrypto.verifySignature(tx.toByteArray(), sig.getSignatureValue().toByteArray(), key);
        } catch (Exception e) {
            throw io.grpc.Status.UNAUTHENTICATED.withDescription("Signature verification error").asRuntimeException();
        }
        if (!ok) {
            throw io.grpc.Status.UNAUTHENTICATED.withDescription("Invalid client signature").asRuntimeException();
        }
    }

    private void verifySequencerBlockSignature(SignedBlock signedBlock) throws io.grpc.StatusRuntimeException {
        if (!signedBlock.hasSignature()) {
            throw io.grpc.Status.UNAUTHENTICATED
                .withDescription("Missing sequencer block signature")
                .asRuntimeException();
        }
        boolean ok;
        try {
            ok = NodeCrypto.verifySignature(
                signedBlock.getBlock().toByteArray(),
                signedBlock.getSignature().getSignatureValue().toByteArray(),
                sequencerPublicKey
            );
        } catch (Exception e) {
            throw io.grpc.Status.UNAUTHENTICATED.withDescription("Sequencer block signature verification error").asRuntimeException();
        }
        if (!ok) {
            throw io.grpc.Status.UNAUTHENTICATED.withDescription("Invalid sequencer block signature").asRuntimeException();
        }
    }


    @Override
    public void createWallet(CreateWalletRequest request, StreamObserver<CreateWalletResponse> responseObserver) {
        debug("Create wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        applyDelay();

        // Validate inputs
        try {
            validateId(request.getUserId(), "User ID");
            validateId(request.getWalletId(), "Wallet ID");
        } catch (IllegalArgumentException e) {
            System.err.println("Failed to create wallet: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
            return;
        }
        // Validate client signature
        Transaction transaction = buildCreateWalletTransaction(request);
        try {
            verifyClientSignature(transaction, request.getSignature(), request.getUserId());
            debug("Client signature verified successfully");
        } catch (io.grpc.StatusRuntimeException e) {
            System.err.println("Client signature verification failed: " + e.getStatus().getDescription());
            responseObserver.onError(e);
            return;
        }

        // Validate organization
        try {
            nodeState.validateUserOrganization(request.getUserId());
        } catch (IllegalArgumentException e) {
            System.err.println("Organization validation failed: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.PERMISSION_DENIED
                .withDescription(e.getMessage()).asRuntimeException());
            return;
        }        

        // Check if transaction already exists in the ledger
        // The sequencer checks for duplicates in the not yet delivered transactions
        String transactionId = request.getTransactionId();
        if (nodeState.transactionExists(transactionId)) {
            if (nodeState.getExecutionSuccess(transactionId)) {
                CreateWalletResponse response = CreateWalletResponse.newBuilder().build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
                return;
            } else {
                responseObserver.onError(nodeState.getExecutionStatus(transactionId).withDescription(nodeState.getExecutionDescription(transactionId)).asRuntimeException());
                return;
            }
        }

        PendingRequest pendingRequest = new PendingRequest();
        pendingTransactions.put(transactionId, pendingRequest);

        // Create signed transaction and send to sequencer
        SignedTransaction signedTransaction = SignedTransaction.newBuilder()
            .setTransaction(transaction)          
            .setSignature(request.getSignature()) 
            .build();

        // Send to sequencer
        sequencerService.broadcast(signedTransaction);

        // Wait for transaction to be executed
        try {
            waitForExecution(pendingRequest);
        } catch (io.grpc.StatusRuntimeException e) {
            responseObserver.onError(e);
            return;
        }
        
        // Send response to client
        if (pendingRequest.success) {
            CreateWalletResponse response = CreateWalletResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } else {
            responseObserver.onError(pendingRequest.errorStatus.withDescription(pendingRequest.errorDescription).asRuntimeException());
        }
    }



    @Override
    public void deleteWallet(DeleteWalletRequest request, StreamObserver<DeleteWalletResponse> responseObserver) {
        debug("Delete wallet requested: userId=" + request.getUserId() + ", walletId=" + request.getWalletId());

        applyDelay();
        
        // Validate inputs
        try {
            validateId(request.getUserId(), "User ID");
            validateId(request.getWalletId(), "Wallet ID");
        } catch (IllegalArgumentException e) {
            System.err.println("Failed to delete wallet: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
            return;
        }
        // Validate client signature
        Transaction transaction = buildDeleteWalletTransaction(request);
        try {
            verifyClientSignature(transaction, request.getSignature(), request.getUserId());
            debug("Client signature verified successfully");
        } catch (io.grpc.StatusRuntimeException e) {
            System.err.println("Client signature verification failed: " + e.getStatus().getDescription());
            responseObserver.onError(e);
            return;
        }
        // Validate organization
        try {
            nodeState.validateUserOrganization(request.getUserId());
        } catch (IllegalArgumentException e) {
            System.err.println("Organization validation failed: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.PERMISSION_DENIED
                .withDescription(e.getMessage()).asRuntimeException());
            return;
        }

        // Check if transaction already exists
        String transactionId = request.getTransactionId();
        if (nodeState.transactionExists(transactionId)) {
            if (nodeState.getExecutionSuccess(transactionId)) {
                DeleteWalletResponse response = DeleteWalletResponse.newBuilder().build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
                return;
            } else {
                responseObserver.onError(nodeState.getExecutionStatus(transactionId).withDescription(nodeState.getExecutionDescription(transactionId)).asRuntimeException());
                return;
            }
        }

        PendingRequest pendingRequest = new PendingRequest();
        pendingTransactions.put(transactionId, pendingRequest);

        // Create signed transaction and send to sequencer
        SignedTransaction signedTransaction = SignedTransaction.newBuilder()
            .setTransaction(transaction)          
            .setSignature(request.getSignature()) 
            .build();

        sequencerService.broadcast(signedTransaction);

        // Wait for transaction to be executed
        try {
            waitForExecution(pendingRequest);
        } catch (io.grpc.StatusRuntimeException e) {
            responseObserver.onError(e);
            return;
        }
        
        // Send response to client
        if (pendingRequest.success) {
            DeleteWalletResponse response = DeleteWalletResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } else {
            responseObserver.onError(pendingRequest.errorStatus.withDescription(pendingRequest.errorDescription).asRuntimeException());
        }
    }



    @Override
    public void transfer(TransferRequest request, StreamObserver<TransferResponse> responseObserver) {
        debug("Transfer requested: srcUserId=" + request.getSrcUserId() + ", srcWalletId=" + request.getSrcWalletId()
        + ", dstWalletId=" + request.getDstWalletId() + ", amount=" + request.getValue());

        applyDelay();

        // Validate inputs
        try {
            validateId(request.getSrcUserId(), "Source User ID");
            validateId(request.getSrcWalletId(), "Source Wallet ID");
            validateId(request.getDstWalletId(), "Destination Wallet ID");
            if (request.getValue() <= 0) {
                throw new IllegalArgumentException("Transfer amount must be positive: " + request.getValue());
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Failed to transfer: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
            return;
        }
        // Validate client signature
        Transaction transaction = buildTransferTransaction(request);
        try {
            verifyClientSignature(transaction, request.getSignature(), request.getSrcUserId());
            debug("Client signature verified successfully");
        } catch (io.grpc.StatusRuntimeException e) {
            System.err.println("Client signature verification failed: " + e.getStatus().getDescription());
            responseObserver.onError(e);
            return;
        }
        // Validate organization
        try {
            nodeState.validateUserOrganization(request.getSrcUserId());
        } catch (IllegalArgumentException e) {
            System.err.println("Organization validation failed: " + e.getMessage());
            responseObserver.onError(io.grpc.Status.PERMISSION_DENIED
                .withDescription(e.getMessage()).asRuntimeException());
            return;
        }

        // Check if transaction already exists
        String transactionId = request.getTransactionId();
        if (nodeState.transactionExists(transactionId)) {
            if (nodeState.getExecutionSuccess(transactionId)) {
                TransferResponse response = TransferResponse.newBuilder().build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();
                return;
            } else {
                responseObserver.onError(nodeState.getExecutionStatus(transactionId).withDescription(nodeState.getExecutionDescription(transactionId)).asRuntimeException());
                return;
            }
        }

        // Check transfer dependencies
        Set<String> deps = nodeState.computeDependenciesForTransfer(request.getSrcWalletId(), request.getDstWalletId());
        nodeState.registerTransferDependencies(request.getTransactionId(), deps);
        // Create request copy with dependencies
        TransferRequest requestWithDeps = request.toBuilder().addAllDependencyTxIds(deps).build();

        boolean sameNodeOrganizationWallets = nodeState.areWalletsInNodeOrganization(requestWithDeps.getSrcWalletId(), requestWithDeps.getDstWalletId());

        if (sameNodeOrganizationWallets) {
            // Create signed transaction and send to sequencer
            SignedTransaction signedTransaction = SignedTransaction.newBuilder()
                .setTransaction(transaction)          
                .setSignature(request.getSignature()) 
                .build();
            sequencerService.broadcast(signedTransaction);

            nodeState.waitUntilDependenciesSatisfied(deps);

            // Check if transaction already exists it could have been executed while waiting for dependencies
            if (nodeState.transactionExists(transactionId) || nodeState.getExecutionResult(transactionId) != null) {
                if (nodeState.getExecutionSuccess(transactionId)) {
                    TransferResponse response = TransferResponse.newBuilder().build();
                    responseObserver.onNext(response);
                    responseObserver.onCompleted();
                    return;
                } else {
                    responseObserver.onError(nodeState.getExecutionStatus(transactionId).withDescription(nodeState.getExecutionDescription(transactionId)).asRuntimeException());
                    return;
                }
            }

            // Validate and execute the transfer locally
            try {
                nodeState.validateAndExecuteTransfer(requestWithDeps.getSrcUserId(), requestWithDeps.getSrcWalletId(), requestWithDeps.getDstWalletId(), requestWithDeps.getValue(), transactionId);

            } catch (IllegalArgumentException e) {
                System.err.println("Failed to transfer " + e.getMessage());
                responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
                return;
            }

            TransferResponse response = TransferResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        // Different organizations, execute in total order
        PendingRequest pendingRequest = new PendingRequest();
        pendingTransactions.put(transactionId, pendingRequest);

        // Create signed transaction and send to sequencer
        SignedTransaction signedTransaction = SignedTransaction.newBuilder()
            .setTransaction(transaction)          
            .setSignature(request.getSignature()) 
            .build();

        sequencerService.broadcast(signedTransaction);

        try {
            waitForExecution(pendingRequest);
        } catch (io.grpc.StatusRuntimeException e) {
            responseObserver.onError(e);
            return;
        }

        if (pendingRequest.success) {
            TransferResponse response = TransferResponse.newBuilder().build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } else {
            responseObserver.onError(pendingRequest.errorStatus
                .withDescription(pendingRequest.errorDescription)
                .asRuntimeException());
        }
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
        synchronized (nodeState) {
            nodeState.addBlockToLedger(block);
            for (Transaction transaction : block.getTransactionsList()) {
                String transactionId = transaction.getTransactionId();

                // Skip execution if this transfer was already optimistically executed
                if (transaction.hasTransfer() && nodeState.wasOptimisticallyExecuted(transactionId)) {
                    debug("Transfer " + transactionId + " already optimistically executed, skipping re-execution");
                    nodeState.confirmOptimisticExecution(transactionId);
                    nodeState.addExecutionResult(transactionId, true, null, null);
                    // No need to notify pending request because the transfer already responded to client
                    pendingTransactions.remove(transactionId);
                    continue;
                }

                try{
                    nodeState.executeTransaction(transaction);
                    nodeState.addExecutionResult(transactionId, true, null, null);
                    debug("Executed transaction successfully");

                    PendingRequest pendingRequest = pendingTransactions.remove(transactionId);
                    if (pendingRequest != null) {
                        synchronized (pendingRequest) {
                            pendingRequest.success = true;
                            pendingRequest.done = true;
                            pendingRequest.notifyAll();
                        }
                    }
                } catch (IllegalArgumentException e){
                    System.err.println("Failed to execute transaction: " + e.getMessage());
                    nodeState.addExecutionResult(transactionId, false, io.grpc.Status.INVALID_ARGUMENT, e.getMessage());
                    PendingRequest pendingRequest = pendingTransactions.remove(transactionId);
                    if (pendingRequest != null) {
                        synchronized (pendingRequest) {
                            pendingRequest.success = false;
                            pendingRequest.errorStatus = io.grpc.Status.INVALID_ARGUMENT;
                            pendingRequest.errorDescription = e.getMessage();
                            pendingRequest.done = true;
                            pendingRequest.notifyAll();
                        }
                    }
                } catch (Exception e) {
                    System.err.println("Error during transaction execution: " + e.getMessage());
                    nodeState.addExecutionResult(transactionId, false, io.grpc.Status.INTERNAL, e.getMessage());
                    PendingRequest pendingRequest = pendingTransactions.remove(transactionId);
                    if (pendingRequest != null) {
                        synchronized (pendingRequest) {
                            pendingRequest.success = false;
                            pendingRequest.errorStatus = io.grpc.Status.INTERNAL;
                            pendingRequest.errorDescription = e.getMessage();
                            pendingRequest.done = true;
                            pendingRequest.notifyAll();
                        }
                    }
                }
            }
        }
    }

    private void waitForExecution(PendingRequest pendingRequest) {
        // Syncronized first, prevents waiting forever when calling wait()
        synchronized (pendingRequest) {
            while (!pendingRequest.done) {
                if (shuttingDown) {
                    throw io.grpc.Status.CANCELLED
                        .withDescription("Node is shutting down")
                        .asRuntimeException();
                }
                try {
                    pendingRequest.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw io.grpc.Status.CANCELLED
                        .withDescription("Interrupted while waiting for block delivery")
                        .asRuntimeException();
                }
            }
        }
    }

    public void shutdown() {
        shuttingDown = true;
        for (PendingRequest pendingRequest : pendingTransactions.values()) {
            synchronized (pendingRequest) {
                pendingRequest.done = true;
                pendingRequest.success = false;
                pendingRequest.errorStatus = io.grpc.Status.CANCELLED;
                pendingRequest.errorDescription = "Node is shutting down";
                pendingRequest.notifyAll();
            }
        }
        blockDeliveryThread.interrupt();
    }

    private class BlockDelivery implements Runnable {
        @Override
        public void run() {
            while (!shuttingDown && !Thread.currentThread().isInterrupted()) {
                try {
                    SignedBlock signedBlock = sequencerService.requestSignedBlock(nextBlockNumber);
                    verifySequencerBlockSignature(signedBlock);
                    debug("Received signed block " + signedBlock.getBlock().getBlockNumber());
                    executeBlock(signedBlock.getBlock());
                    nextBlockNumber++;

                } catch (Exception e) {
                    if (!shuttingDown) {
                        System.err.println("Error delivering block: " + e.getMessage());
                    }
                }
            }
        }
    }

    private static final class PendingRequest {
        private volatile boolean done = false;
        private boolean success = false;
        private io.grpc.Status errorStatus = null;
        private String errorDescription = null;
    }

}
