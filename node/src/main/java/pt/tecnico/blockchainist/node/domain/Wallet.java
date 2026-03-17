package pt.tecnico.blockchainist.node.domain;

public class Wallet {
    private final String walletId;
    private final String userId;
    private long balance;

    public Wallet(String walletId, String userId) {
        this.walletId = walletId;
        this.userId = userId;
        this.balance = 0L;
    }

    public long getBalance() {
        return balance;
    }

    public void deposit(long value) {
        balance += value;
    }

    public void withdraw(long value) {
        balance -= value;
    }

    public String getUserId() {
        return userId;
    }

    public String getWalletId() {
        return walletId;
    }
}
