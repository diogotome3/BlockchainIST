package pt.tecnico.blockchainist.sequencer.domain;

import java.util.ArrayList;
import java.util.List;
import pt.tecnico.blockchainist.contract.Transaction;

public class SequencerState {

    private final List<Transaction> transactions = new ArrayList<>();
    private int nextSequenceNumber = 1;

    // Adds a transaction to the sequencer and returns its assigned sequence number
    public synchronized int broadcast(Transaction transaction) {
        transactions.add(transaction);
        int sequenceNumber = nextSequenceNumber++;
        return sequenceNumber;
    }

    // Returns the transaction with the given sequence number
    public synchronized Transaction getTransaction(int seqNum) {
        if (seqNum < 1 || seqNum > transactions.size()) {
            throw new IllegalArgumentException("Invalid sequence number: " + seqNum);
        }
        return transactions.get(seqNum - 1);
    }

    public synchronized int getTransactionCount() {
        return transactions.size();
    }
    
}
