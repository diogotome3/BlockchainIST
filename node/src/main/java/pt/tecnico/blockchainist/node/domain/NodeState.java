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

    public synchronized void executeTransaction(Transaction transaction) {

        ledger.add(transaction);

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


    private void createWallet(String userId, String walletId) {
        if(walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet already exists: " + walletId);
        }

        walletUser.put(walletId, userId);
        walletBalance.put(walletId, 0L);
    }


    private void deleteWallet(String userId, String walletId) {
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


    private void transfer(String srcUserId, String srcWalletId, String dstWalletId, Long amount) {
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


    // Validation methods
    private void validateCreateWallet(String userId, String walletId) {
        if(walletUser.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet already exists: " + walletId);
        }
    }

    private void validateDeleteWallet(String userId, String walletId) {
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

    private void validateTransfer(String srcUserId, String srcWalletId, String dstWalletId, Long amount) {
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
