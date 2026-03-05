package pt.tecnico.blockchainist.node.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;

public class NodeState {
    
    // - The set of wallets, indexed by their identifiers, and their owner user identifiers (including the 'bc' wallet)
    // - The balance of each wallet
    // - The transaction ledger (up to A.2, a chain of individual transactions; after B.1, a chain of blocks)

    private Map<String, String> walletUser;    // walletId -> userId
    private Map<String, Long> walletBalance;     // walletId -> balance
    private List<Transaction> ledger; 

    public NodeState() {
        this.walletUser = new HashMap<>();
        this.walletBalance = new HashMap<>();
        this.ledger = new ArrayList<>();

        walletUser.put("bc", "BC");
        walletBalance.put("bc", 1000L);
    }


    public synchronized void createWallet(String userId, String walletId) {
        if(walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet already exists: " + walletId);
        }

        walletUser.put(walletId, userId);
        walletBalance.put(walletId, 0L);
    }


    public synchronized void deleteWallet(String userId, String walletId) {
        if(!walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet does not exist: " + walletId);
        }
        if(walletBalance.get(walletId) != 0L) {
            throw new IllegalArgumentException("Wallet: " + walletId + " balance is not zero: " + walletBalance.get(walletId));
        }
        if(!walletUser.get(walletId).equals(userId)) {
            throw new IllegalArgumentException("User " + userId + " does not own wallet " + walletId);
        }

        walletUser.remove(walletId);
        walletBalance.remove(walletId);
    }


    public synchronized void transfer(String srcUserId, String srcWalletId, String dstWalletId, Long amount) {
        if(!walletUser.containsKey(srcWalletId)) {
            throw new IllegalArgumentException("Source wallet does not exist: " + srcWalletId);
        }
        if(!walletUser.containsKey(dstWalletId)) {
            throw new IllegalArgumentException("Destination wallet does not exist: " + dstWalletId);
        }
        if(!walletUser.get(srcWalletId).equals(srcUserId)) {
            throw new IllegalArgumentException("User: " + srcUserId + " does not own source wallet: " + srcWalletId);
        }
        if(amount <= 0) {
            throw new IllegalArgumentException("Transfer amount must be positive: " + amount);
        }
        if(walletBalance.get(srcWalletId) < amount) {
            throw new IllegalArgumentException("Source wallet: " + srcWalletId + " balance is insufficient: " + walletBalance.get(srcWalletId));
        }

        walletBalance.put(srcWalletId, walletBalance.get(srcWalletId) - amount);
        walletBalance.put(dstWalletId, walletBalance.get(dstWalletId) + amount);
    }


    public synchronized long readBalance(String walletId) { // Não é transação
        if(!walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet does not exist: " + walletId);
        }
        return walletBalance.get(walletId);
    }


    public synchronized List<Transaction> getBlockchainState() { // Não é transação
        List<Transaction> ledgerCopy = new ArrayList<>(ledger);
        return ledgerCopy;
    }

    public synchronized void addTransactionToLedger(Transaction transaction) {
        ledger.add(transaction);
    }

    // Validation methods (check if operation would succeed without executing)
    public synchronized void validateCreateWallet(String userId, String walletId) {
        if(walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet already exists: " + walletId);
        }
    }

    public synchronized void validateDeleteWallet(String userId, String walletId) {
        if(!walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet does not exist: " + walletId);
        }
        if(walletBalance.get(walletId) != 0L) {
            throw new IllegalArgumentException("Wallet: " + walletId + " balance is not zero: " + walletBalance.get(walletId));
        }
        if(!walletUser.get(walletId).equals(userId)) {
            throw new IllegalArgumentException("User " + userId + " does not own wallet " + walletId);
        }
    }

    public synchronized void validateTransfer(String srcUserId, String srcWalletId, String dstWalletId, Long amount) {
        if(!walletUser.containsKey(srcWalletId)) {
            throw new IllegalArgumentException("Source wallet does not exist: " + srcWalletId);
        }
        if(!walletUser.containsKey(dstWalletId)) {
            throw new IllegalArgumentException("Destination wallet does not exist: " + dstWalletId);
        }
        if(!walletUser.get(srcWalletId).equals(srcUserId)) {
            throw new IllegalArgumentException("User: " + srcUserId + " does not own source wallet: " + srcWalletId);
        }
        if(amount <= 0) {
            throw new IllegalArgumentException("Transfer amount must be positive: " + amount);
        }
        if(walletBalance.get(srcWalletId) < amount) {
            throw new IllegalArgumentException("Source wallet: " + srcWalletId + " balance is insufficient: " + walletBalance.get(srcWalletId));
        }
    }

}
