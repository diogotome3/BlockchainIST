package pt.tecnico.blockchainist.node.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import pt.tecnico.blockchainist.contract.CreateWalletRequest;
import pt.tecnico.blockchainist.contract.DeleteWalletRequest;
import pt.tecnico.blockchainist.contract.Transaction;
import pt.tecnico.blockchainist.contract.TransferRequest;
import pt.tecnico.blockchainist.contract.Block;

public class NodeState {

    private Map<String, Wallet> wallets; // walletId -> Wallet
    private List<Block> ledger; 

    public NodeState() {
        this.wallets = new HashMap<>();
        this.ledger = new ArrayList<>();

        wallets.put("bc", new Wallet("bc", "BC"));
        wallets.get("bc").deposit(1000L);
    }


    public synchronized void executeTransaction(Transaction transaction) {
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

    public synchronized void addBlockToLedger(Block block) {
        ledger.add(block);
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


    public synchronized long readBalance(String walletId) { // Não é transação
        if(!wallets.containsKey(walletId)) {
            throw new IllegalArgumentException("Wallet does not exist: " + walletId);
        }
        return wallets.get(walletId).getBalance();
    }


    public synchronized List<Block> getBlockchainState() { // Não é transação
        List<Block> ledgerCopy = new ArrayList<>(ledger);
        return ledgerCopy;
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

}
