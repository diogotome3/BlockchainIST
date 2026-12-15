package pt.tecnico.blockchainist.client;

import java.security.PrivateKey;
import java.util.ArrayList;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import com.google.protobuf.ByteString;

import java.util.UUID;
import io.grpc.stub.StreamObserver;

import io.grpc.StatusRuntimeException;
import pt.tecnico.blockchainist.client.grpc.ClientNodeService;
import pt.tecnico.blockchainist.client.security.ClientCrypto;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.CreateWalletResponse;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletResponse;
import pt.tecnico.blockchainist.contract.GetBlockchainStateResponse;
import pt.tecnico.blockchainist.contract.ReadBalanceResponse;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.TransferResponse;
import pt.tecnico.blockchainist.contract.Signature;

public class CommandProcessor {

    private static final String SPACE = " ";
    private static final String CREATE_BLOCKING = "C";
    private static final String CREATE_ASYNC = "c";
    private static final String DELETE_BLOCKING = "E";
    private static final String DELETE_ASYNC = "e";
    private static final String BALANCE_BLOCKING = "S";
    private static final String TRANSFER_BLOCKING = "T";
    private static final String TRANSFER_ASYNC = "t";
    private static final String DEBUG_BLOCKCHAIN_STATE = "B";
    private static final String PAUSE = "P";
    private static final String EXIT = "X";

    private static final Pattern ID_PATTERN = Pattern.compile("^[a-zA-Z0-9]+$");

    private final AtomicLong commandCounter = new AtomicLong(0);
    private final ArrayList<ClientNodeService> nodes;

    private final Map<String, PrivateKey> privateKeys = new ConcurrentHashMap<>();

    public CommandProcessor(ArrayList<ClientNodeService> nodes) {
        this.nodes = nodes;
    }

    void userInputLoop() {

        Scanner scanner = new Scanner(System.in);
        boolean exit = false;

        while (!exit) {
            System.out.print("\n> ");
            String line = scanner.nextLine().trim();
            String[] split = line.split(SPACE);
            try {
                switch (split[0]) {
                    case CREATE_BLOCKING:
                        this.create(split, true);
                        break;

                    case CREATE_ASYNC:
                        this.create(split, false);
                        break;

                    case DELETE_BLOCKING:
                        this.delete(split, true);
                        break;

                    case DELETE_ASYNC:
                        this.delete(split, false);
                        break;

                    case BALANCE_BLOCKING:
                        this.balance(split);
                        break;

                    case TRANSFER_BLOCKING:
                        this.transfer(split, true);
                        break;

                    case TRANSFER_ASYNC:
                        this.transfer(split, false);
                        break;

                    case DEBUG_BLOCKCHAIN_STATE:
                        this.debugBlockchainState(split);
                        break;

                    case PAUSE:
                        this.pause(split);
                        break;

                    case EXIT:
                        exit = true;
                        break;

                    default:
                        printUsage();
                        break;
                }
            } catch (IllegalArgumentException e) {
                System.err.println("Error: " + e.getMessage());
                printUsage();
            }
        }
        scanner.close();
        // Shutdown gRPC channels
        for (ClientNodeService node : nodes) {
            node.shutdown();
        }
    }

    private PrivateKey getUserPrivateKey(String userId) throws RuntimeException {
        return privateKeys.computeIfAbsent(userId, id -> {
            try { 
                return ClientCrypto.loadUserPrivateKey(id); 
            } catch (Exception e) { 
                throw new RuntimeException("Failed to load private key for " + id, e); 
            }
        });
    }

    private byte[] signTransaction(Transaction tx, String userId) throws RuntimeException {
        try {
            return ClientCrypto.signTransactionBytes(tx.toByteArray(), getUserPrivateKey(userId));
        } catch (Exception e) {
            throw new RuntimeException("Failed to sign transaction", e);
        }
    }

    private void create(String[] split, boolean isBlocking) {
        this.checkCreateCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String userId = split[1];
        String walletId = split[2];
        Integer nodeIndex = Integer.parseInt(split[3]);
        Integer nodeDelay = Integer.parseInt(split[4]);

        String transactionId = UUID.randomUUID().toString();
        CreateWalletRequest request = CreateWalletRequest.newBuilder()
            .setUserId(userId)
            .setWalletId(walletId)
            .setTransactionId(transactionId)
            .build();
        
        Transaction tx = Transaction.newBuilder()
            .setTransactionId(transactionId)
            .setCreateWallet(request)
            .build();

        byte[] signatureValue;
        try {
            signatureValue = signTransaction(tx, userId);
        } catch (RuntimeException e) {
            System.err.println("Failed to sign transaction: " + e.getMessage());
            return;
        }
        Signature signature = Signature.newBuilder()
            .setSignerId(userId)
            .setSignatureValue(ByteString.copyFrom(signatureValue))
            .build();

        CreateWalletRequest signedRequest = request.toBuilder().setSignature(signature).build();

        // Non blocking
        if (!isBlocking) {
            nodes.get(nodeIndex).createWalletAsync(signedRequest, nodeDelay, new StreamObserver<CreateWalletResponse>() {
                @Override
                public void onNext(CreateWalletResponse response) {
                    System.out.println("OK " + commandNumber);
                    System.out.print(response.toString());
                }

                @Override
                public void onError(Throwable t) {
                     if (t instanceof StatusRuntimeException) {
                        StatusRuntimeException e = (StatusRuntimeException) t;
                        System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                    } else {
                        System.err.println("ERRO " + commandNumber + "\n" + t.getMessage());
                    }
                }

                @Override
                public void onCompleted() {
                }
            });
            return;
        }

        // Blocking
        for (int attempt = 0; attempt < nodes.size(); attempt++) {
            int i = (nodeIndex + attempt) % nodes.size();

            try {
                CreateWalletResponse response = nodes.get(i).createWallet(signedRequest, nodeDelay);
                System.out.println("OK " + commandNumber);
                System.out.print(response.toString());
                return;
            } catch (StatusRuntimeException e) {
                io.grpc.Status.Code code = e.getStatus().getCode();

                if (code == io.grpc.Status.Code.DEADLINE_EXCEEDED
                            || code == io.grpc.Status.Code.UNAVAILABLE
                            || code == io.grpc.Status.Code.CANCELLED) {
                    continue;
                }
                System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                return;
            }
        }
        // If there is no nodes available, or all nodes timeout, return error to client
        System.err.println("ERRO " + commandNumber + "\n" + "No nodes available");
    }


    private void delete(String[] split, boolean isBlocking) {
        this.checkDeleteCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String userId = split[1];
        String walletId = split[2];
        Integer nodeIndex = Integer.parseInt(split[3]);
        Integer nodeDelay = Integer.parseInt(split[4]);

        String transactionId = UUID.randomUUID().toString();
        DeleteWalletRequest request = DeleteWalletRequest.newBuilder()
            .setUserId(userId)
            .setWalletId(walletId)
            .setTransactionId(transactionId)
            .build();

        Transaction tx = Transaction.newBuilder()
            .setTransactionId(transactionId)
            .setDeleteWallet(request)
            .build();

        byte[] signatureValue;
        try {
            signatureValue = signTransaction(tx, userId);
        } catch (RuntimeException e) {
            System.err.println("Failed to sign transaction: " + e.getMessage());
            return;
        }
        Signature signature = Signature.newBuilder()
            .setSignerId(userId)
            .setSignatureValue(ByteString.copyFrom(signatureValue))
            .build();

        DeleteWalletRequest signedRequest = request.toBuilder().setSignature(signature).build();

        // Non blocking
        if (!isBlocking) {
            nodes.get(nodeIndex).deleteWalletAsync(signedRequest, nodeDelay, new StreamObserver<DeleteWalletResponse>() {
                @Override
                public void onNext(DeleteWalletResponse response) {
                    System.out.println("OK " + commandNumber);
                    System.out.print(response.toString());
                }

                @Override
                public void onError(Throwable t) {
                     if (t instanceof StatusRuntimeException) {
                        StatusRuntimeException e = (StatusRuntimeException) t;
                        System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                    } else {
                        System.err.println("ERRO " + commandNumber + "\n" + t.getMessage());
                    }
                }

                @Override
                public void onCompleted() {
                }
            });
            return;
        }

        // Blocking
        for (int attempt = 0; attempt < nodes.size(); attempt++) {
            int i = (nodeIndex + attempt) % nodes.size();

            try {
                DeleteWalletResponse response = nodes.get(i).deleteWallet(signedRequest, nodeDelay);
                System.out.println("OK " + commandNumber);
                System.out.print(response.toString());
                return;
            } catch (StatusRuntimeException e) {
                io.grpc.Status.Code code = e.getStatus().getCode();

                if (code == io.grpc.Status.Code.DEADLINE_EXCEEDED
                            || code == io.grpc.Status.Code.UNAVAILABLE 
                            || code == io.grpc.Status.Code.CANCELLED) {
                    continue;
                }
                System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                return;
            }
        }
        // If there is no nodes available, or all nodes timeout, return error to client
        System.err.println("ERRO " + commandNumber + "\n" + "No nodes available");
    }


    private void transfer(String[] split, boolean isBlocking) {
        this.checkTransferCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String sourceUserId = split[1];
        String sourceWalletId = split[2];
        String destinationWalletId = split[3];
        Long amount = Long.parseLong(split[4]);
        Integer nodeIndex = Integer.parseInt(split[5]);
        Integer nodeDelay = Integer.parseInt(split[6]);

        String transactionId = UUID.randomUUID().toString();
        TransferRequest request = TransferRequest.newBuilder()
            .setSrcUserId(sourceUserId)
            .setSrcWalletId(sourceWalletId)
            .setDstWalletId(destinationWalletId)
            .setValue(amount)
            .setTransactionId(transactionId)
            .build();

        Transaction tx = Transaction.newBuilder()
            .setTransactionId(transactionId)
            .setTransfer(request)
            .build();

        byte[] signatureValue;
        try {
            signatureValue = signTransaction(tx, sourceUserId);
        } catch (RuntimeException e) {
            System.err.println("Failed to sign transaction: " + e.getMessage());
            return;
        }
        Signature signature = Signature.newBuilder()
            .setSignerId(sourceUserId)
            .setSignatureValue(ByteString.copyFrom(signatureValue))
            .build();

        TransferRequest signedRequest = request.toBuilder().setSignature(signature).build();
        

        // Non blocking
        if (!isBlocking) {
            nodes.get(nodeIndex).transferAsync(signedRequest, nodeDelay, new StreamObserver<TransferResponse>() {
                @Override
                public void onNext(TransferResponse response) {
                    System.out.println("OK " + commandNumber);
                    System.out.print(response.toString());
                }

                @Override
                public void onError(Throwable t) {
                     if (t instanceof StatusRuntimeException) {
                        StatusRuntimeException e = (StatusRuntimeException) t;
                        System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                    } else {
                        System.err.println("ERRO " + commandNumber + "\n" + t.getMessage());
                    }
                }

                @Override
                public void onCompleted() {
                }
            });
            return;
        }

        // Blocking
        for (int attempt = 0; attempt < nodes.size(); attempt++) {
            int i = (nodeIndex + attempt) % nodes.size();

            try {
                TransferResponse response = nodes.get(i).transfer(signedRequest, nodeDelay);
                System.out.println("OK " + commandNumber);
                System.out.print(response.toString());
                return;
            } catch (StatusRuntimeException e) {
                io.grpc.Status.Code code = e.getStatus().getCode();

                if (code == io.grpc.Status.Code.DEADLINE_EXCEEDED
                            || code == io.grpc.Status.Code.UNAVAILABLE 
                            || code == io.grpc.Status.Code.CANCELLED) {
                    continue;
                }
                System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                return;
            }
        }
        // If there is no nodes available, or all nodes timeout, return error to client
        System.err.println("ERRO " + commandNumber + "\n" + "No nodes available");
    }


    private void balance(String[] split) {
        this.checkBalanceCommandArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        String walletId = split[1];
        Integer nodeIndex = Integer.parseInt(split[2]);
        Integer nodeDelay = Integer.parseInt(split[3]);

        for (int attempt = 0; attempt < nodes.size(); attempt++) {
            int i = (nodeIndex + attempt) % nodes.size();

            try {
                ReadBalanceResponse response = nodes.get(i).readBalance(walletId, nodeDelay);
                System.out.println("OK " + commandNumber);
                System.out.println(response.getBalance());
                return;
            } catch (StatusRuntimeException e) {
                io.grpc.Status.Code code = e.getStatus().getCode();

                if (code == io.grpc.Status.Code.DEADLINE_EXCEEDED
                            || code == io.grpc.Status.Code.UNAVAILABLE 
                            || code == io.grpc.Status.Code.CANCELLED) {
                    continue;
                }
                System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                return;
            }
        }
        // If there is no nodes available, or all nodes timeout, return error to client
        System.err.println("ERRO " + commandNumber + "\n" + "No nodes available");
    }


    private void debugBlockchainState(String[] split) {
        this.checkDebugBlockchainStateArgs(split);

        Long commandNumber = this.commandCounter.incrementAndGet();

        Integer nodeIndex = Integer.parseInt(split[1]);

        for (int attempt = 0; attempt < nodes.size(); attempt++) {
            int i = (nodeIndex + attempt) % nodes.size();

            try {
                GetBlockchainStateResponse response = nodes.get(i).getBlockchainState();
                System.out.println("OK " + commandNumber);
                System.out.print(response.toString());
                return;
            } catch (StatusRuntimeException e) {
                io.grpc.Status.Code code = e.getStatus().getCode();

                if (code == io.grpc.Status.Code.DEADLINE_EXCEEDED
                            || code == io.grpc.Status.Code.UNAVAILABLE 
                            || code == io.grpc.Status.Code.CANCELLED) {
                    continue;
                }
                System.err.println("ERRO " + commandNumber + "\n" + e.getStatus().getDescription());
                return;
            }
        }
        // If there is no nodes available, or all nodes timeout, return error to client
        System.err.println("ERRO " + commandNumber + "\n" + "No nodes available");
    }


    private void pause(String[] split) { 
        this.checkPauseArgs(split);

        Integer time;

        time = Integer.parseInt(split[1]);

        try {
            Thread.sleep(time * 1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    private void checkCreateCommandArgs(String[] split) {
        // C|c <user_id> <wallet_id> <node_index> <node_delay>
        if (split.length != 5) {
            throw new IllegalArgumentException("Expected 5 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException("Expected User ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        if (!ID_PATTERN.matcher(split[2]).matches()) {
            throw new IllegalArgumentException("Expected Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[2] + "\"");
        }

        try {
            int nodeIndex = Integer.parseInt(split[3]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[4]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected initial balance, node number, and node delay to be integers");
        }
    }

    private void checkDeleteCommandArgs(String[] split) {
        // E|e <user_id> <wallet_id> <node_index> <node_delay>
        if (split.length != 5) {
            throw new IllegalArgumentException("Expected 5 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException("Expected User ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        if (!ID_PATTERN.matcher(split[2]).matches()) {
            throw new IllegalArgumentException("Expected Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[2] + "\"");
        }

        try {
            int nodeIndex = Integer.parseInt(split[3]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[4]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected node number and node delay to be integers");
        }
    }

    private void checkBalanceCommandArgs(String[] split) {
        // S|s <wallet_id> <node_index> <node_delay>
        if (split.length != 4) {
            throw new IllegalArgumentException("Expected 4 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException("Expected Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        try {
            int nodeIndex = Integer.parseInt(split[2]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[3]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected node number and node delay to be integers");
        }
    }

    private void checkTransferCommandArgs(String[] split) {
        // T|t <source_user_id> <source_wallet_id> <destination_wallet_id> <amount> <node_index> <node_delay>
        if (split.length != 7) {
            throw new IllegalArgumentException("Expected 7 arguments, got " + split.length);
        }

        if (!ID_PATTERN.matcher(split[1]).matches()) {
            throw new IllegalArgumentException("Expected Source User ID to be composed of ASCII alphanumeric characters, got \"" + split[1] + "\"");
        }

        if (!ID_PATTERN.matcher(split[2]).matches()) {
            throw new IllegalArgumentException("Expected Source Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[2] + "\"");
        }

        if (!ID_PATTERN.matcher(split[3]).matches()) {
            throw new IllegalArgumentException("Expected Destination Wallet ID to be composed of ASCII alphanumeric characters, got \"" + split[3] + "\"");
        }

        try {
            if (Long.parseLong(split[4]) < 0) {
                throw new IllegalArgumentException("Amount cannot be negative");
            }
            int nodeIndex = Integer.parseInt(split[5]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
            if (Integer.parseInt(split[6]) < 0) {
                throw new IllegalArgumentException("Node delay cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected amount, node number, and node delay to be integers");
        }
    }

    private void checkDebugBlockchainStateArgs(String[] split) {
        // B <node_index>
        if (split.length != 2) {
            throw new IllegalArgumentException("Expected 2 arguments, got " + split.length);
        }

        try {
            int nodeIndex = Integer.parseInt(split[1]);
            if (nodeIndex < 0 || nodeIndex >= this.nodes.size()) {
                throw new IllegalArgumentException("Node index must be between 0 and " + (this.nodes.size() - 1));
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected node index to be an integer");
        }
    }

    private void checkPauseArgs(String[] split) {
        // P <integer>
        if (split.length != 2) {
            throw new IllegalArgumentException("Expected 2 arguments, got " + split.length);
        }

        try {
            if (Integer.parseInt(split[1]) < 0) {
                throw new IllegalArgumentException("Pause time cannot be negative");
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected pause time to be an integer");
        }
    }

    private static void printUsage() {
        System.err.println("Usage:\n" +
                "- C|c <user_id> <wallet_id> <node_index> <node_delay>\n" +
                "- E|e <user_id> <wallet_id> <node_index> <node_delay>\n" +
                "- S|s <wallet_id> <node_index> <node_delay>\n" +
                "- T|t <source_user_id> <source_wallet_id> <destination_wallet_id> <amount> <node_index> <node_delay>\n" +
                "- B <node_index>\n" +
                "- P <integer>\n" +
                "- X\n");
    }
}
