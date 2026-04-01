package pt.tecnico.blockchainist.node.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import pt.tecnico.blockchainist.contract.Block;
import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;

public class NodeState {

    private static final Map<String, String> USER_ORG_MAP = Map.ofEntries(
        Map.entry("BC", "OrgA"), Map.entry("Alice", "OrgA"), 
        Map.entry("Bob", "OrgA"), Map.entry("Charlie", "OrgA"), 
        Map.entry("David", "OrgB"), Map.entry("Emma", "OrgB"),
        Map.entry("Fred", "OrgB"), Map.entry("Ginger", "OrgC"), 
        Map.entry("Henry", "OrgC"), Map.entry("Iris", "OrgC")
    );

    private Map<String, Wallet> wallets; // walletId -> Wallet
    private List<Block> ledger;
    // Used to check quickly if a transaction has already been executed
    private Map<String, Transaction> transactions; // transactionId -> Transaction
    // Used to store execution results of transactions, so every node has the result of every transaction
    // Needed for duplicate transactions, if the client retries a transaction to another node, the node can return the same result without executing it again
    private Map<String, ExecutionResult> executionResults;
    private final String organization;

    // Set of transaction IDs that were optimistically executed (transfers only)
    private final Set<String> optimisticallyExecuted = new HashSet<>();

    // Last transfer known for each wallet, used to compute dependencies for new transfers
    private final Map<String, String> lastTransferByWallet = new HashMap<>();

    // Dependencies of each transfer
    private final Map<String, Set<String>> transferDependencies = new HashMap<>();
    
    private final Object stateLock = new Object(); // lock for wallets/ledger/transactions
    private final Object resultsLock = new Object(); // lock for transaction results

    public NodeState(String organization) {
        this.organization = organization;
        this.wallets = new HashMap<>();
        this.ledger = new ArrayList<>();
        this.transactions = new HashMap<>();
        this.executionResults = new HashMap<>();

        wallets.put("bc", new Wallet("bc", "BC"));
        wallets.get("bc").deposit(1000L);
    }


    public void executeTransaction(Transaction transaction) {
        synchronized (stateLock) {
            if (transaction.hasCreateWallet()) {
                CreateWalletRequest request = transaction.getCreateWallet();
                validateCreateWallet(request.getUserId(), request.getWalletId());
                createWallet(request.getUserId(), request.getWalletId());

            } else if (transaction.hasDeleteWallet()) {
                DeleteWalletRequest request = transaction.getDeleteWallet();
                validateDeleteWallet(request.getUserId(), request.getWalletId());
                deleteWallet(request.getUserId(), request.getWalletId());

            } else if (transaction.hasTransfer()) {
                TransferRequest request = transaction.getTransfer();
                validateTransfer(request.getSrcUserId(), request.getSrcWalletId(), request.getDstWalletId(), request.getValue());
                transfer(request.getSrcUserId(), request.getSrcWalletId(), request.getDstWalletId(), request.getValue());
            }
        }
    }

    public void addBlockToLedger(Block block) {
        synchronized (stateLock) {
            ledger.add(block);
            // Add also transactions to the map
            for (Transaction transaction : block.getTransactionsList()) {
                transactions.put(transaction.getTransactionId(), transaction);
            }
        }
    }


    private void createWallet(String userId, String walletId) {
        wallets.put(walletId, new Wallet(walletId, userId));
    }

    private void deleteWallet(String userId, String walletId) {
        wallets.remove(walletId);
    }

    private void transfer(String srcUserId, String srcWalletId, String dstWalletId, Long amount) {
        wallets.get(srcWalletId).withdraw(amount);
        wallets.get(dstWalletId).deposit(amount);
    }

    
    public long readBalance(String walletId) { // Não é transação
        synchronized (stateLock) {
            if(!wallets.containsKey(walletId)) {
                throw new IllegalArgumentException("Wallet does not exist: " + walletId);
            }
            return wallets.get(walletId).getBalance();
        }
    }

    public List<Block> getBlockchainState() { // Não é transação
        synchronized (stateLock) {
            List<Block> ledgerCopy = new ArrayList<>(ledger);
            return ledgerCopy;
        }
    }

    public boolean transactionExists(String transactionId) {
        synchronized (stateLock) {
            return transactions.containsKey(transactionId);
        }
    }

    public String getOrganization() {
        return organization;
    }


    // Validation methods
    private void validateCreateWallet(String userId, String walletId) {
        if(wallets.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet already exists: " + walletId);
        }
    }

    private void validateDeleteWallet(String userId, String walletId) {
        if(!wallets.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet does not exist: " + walletId);
        }
        if(wallets.get(walletId).getBalance() != 0L) {
            throw new IllegalArgumentException("Wallet: " + walletId + " balance is not zero: " + wallets.get(walletId).getBalance());
        }
        if(!wallets.get(walletId).getUserId().equals(userId)) {
            throw new IllegalArgumentException("User " + userId + " does not own wallet " + walletId);
        }
    }

    private void validateTransfer(String srcUserId, String srcWalletId, String dstWalletId, Long amount) {
        if(!wallets.containsKey(srcWalletId)) {
            throw new IllegalArgumentException("Source wallet does not exist: " + srcWalletId);
        }
        if(!wallets.containsKey(dstWalletId)) {
            throw new IllegalArgumentException("Destination wallet does not exist: " + dstWalletId);
        }
        if(!wallets.get(srcWalletId).getUserId().equals(srcUserId)) {
            throw new IllegalArgumentException("User: " + srcUserId + " does not own source wallet: " + srcWalletId);
        }
        if(amount <= 0) {
            throw new IllegalArgumentException("Transfer amount must be positive: " + amount);
        }
        if(wallets.get(srcWalletId).getBalance() < amount) {
            throw new IllegalArgumentException("Source wallet: " + srcWalletId + " balance is insufficient: " + wallets.get(srcWalletId).getBalance());
        }
    }

    public void validateUserOrganization(String userId) {
        String userOrg = USER_ORG_MAP.get(userId);
        if (userOrg == null) {
            throw new IllegalArgumentException("Unknown user: " + userId);
        }
        if (!userOrg.equals(organization)) {
            throw new IllegalArgumentException(
                "User " + userId + " belongs to " + userOrg + ", not " + organization);
        }
    }

    public boolean areWalletsInNodeOrganization(String srcWalletId, String dstWalletId) {
        synchronized (stateLock) {
            Wallet srcWallet = wallets.get(srcWalletId);
            Wallet dstWallet = wallets.get(dstWalletId);

            if (srcWallet == null || dstWallet == null) {
                return false;
            }

            String srcOrg = USER_ORG_MAP.get(srcWallet.getUserId());
            String dstOrg = USER_ORG_MAP.get(dstWallet.getUserId());

            return organization.equals(srcOrg) && organization.equals(dstOrg);
        }
    }

    // Validates and optimistically executes a transfer, the transfer is applied to local state immediately
    public void validateAndExecuteTransfer(String srcUserId, String srcWalletId, String dstWalletId, long amount, String transactionId) {
        synchronized (stateLock) {
            validateTransfer(srcUserId, srcWalletId, dstWalletId, amount);
            transfer(srcUserId, srcWalletId, dstWalletId, amount);
            optimisticallyExecuted.add(transactionId);
            updateLastTransferPointers(transactionId, srcWalletId, dstWalletId);
            stateLock.notifyAll();
        }
    }
    
    // Return true if transfer was already executed
    public boolean wasOptimisticallyExecuted(String transactionId) {
        synchronized (stateLock) {
            return optimisticallyExecuted.contains(transactionId);
        }
    }

    public void confirmOptimisticExecution(String transactionId) {
        synchronized (stateLock) {
            optimisticallyExecuted.remove(transactionId);
            stateLock.notifyAll();
        }
    }

    public Set<String> computeDependenciesForTransfer(String srcWalletId, String dstWalletId) {
        synchronized (stateLock) {
            Set<String> deps = new HashSet<>();
            String srcLast = lastTransferByWallet.get(srcWalletId);
            String dstLast = lastTransferByWallet.get(dstWalletId);
            if (srcLast != null) deps.add(srcLast);
            if (dstLast != null) deps.add(dstLast);
            return deps;
        }
    }

    public void registerTransferDependencies(String txId, Set<String> deps) {
        synchronized (stateLock) {
            transferDependencies.put(txId, new HashSet<>(deps));
        }
    }

    // public boolean areDependenciesSatisfied(Set<String> deps) {
    //     synchronized (stateLock) {
    //         for (String dep : deps) {
    //             // If a dependency is not in the ledger and was not optimistically executed, then it's still pending
    //             if (!executionResults.containsKey(dep) && !optimisticallyExecuted.contains(dep)) {
    //                 return false;
    //             }
    //         }
    //         return true;
    //     }
    // }

    public void waitUntilDependenciesSatisfied(Set<String> deps) {
        synchronized (stateLock) {
            while (!areDependenciesSatisfied(deps)) {
                try {
                    stateLock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting dependencies", e);
                }
            }
        }
    }

    private boolean areDependenciesSatisfied(Set<String> deps) {
        for (String dep : deps) {
            if (!executionResults.containsKey(dep) && !optimisticallyExecuted.contains(dep)) {
                return false;
            }
        }
        return true;
    }

    private void updateLastTransferPointers(String txId, String srcWalletId, String dstWalletId) {
        lastTransferByWallet.put(srcWalletId, txId);
        lastTransferByWallet.put(dstWalletId, txId);
    }





 
    // Executions methods
    public void addExecutionResult(String transactionId, boolean success, io.grpc.Status status, String description) {
        synchronized (resultsLock) {
            executionResults.put(transactionId, new ExecutionResult(success, status, description));
        }
    }

    public ExecutionResult getExecutionResult(String transactionId) {
        synchronized (resultsLock) {
            return executionResults.get(transactionId);
        }
    }

    public boolean getExecutionSuccess(String transactionId) {
        synchronized (resultsLock) {
            return executionResults.get(transactionId).success;
        }
    }

    public io.grpc.Status getExecutionStatus(String transactionId) {
        synchronized (resultsLock) {
            return executionResults.get(transactionId).status;
        }
    }

    public String getExecutionDescription(String transactionId) {
        synchronized (resultsLock) {
            return executionResults.get(transactionId).description;
        }
    }

    private static final class ExecutionResult {
        final boolean success;
        final io.grpc.Status status; 
        final String description;    

        ExecutionResult(boolean success, io.grpc.Status status, String description) {
            this.success = success;
            this.status = status;
            this.description = description;
        }
    }

}
